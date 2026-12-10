package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestBufferReadValuesAt(t *testing.T) {
	type element struct{ Value *int32 }
	type row struct {
		Optional *int32
		Repeated []element
	}
	schema := parquet.SchemaOf(new(row))
	for _, api := range []string{"Buffer", "GenericBuffer"} {
		for column, name := range []string{"optional", "repeated"} {
			t.Run(api+"/"+name, func(t *testing.T) {
				for size := 1; size <= 6; size++ {
					for mask := 0; mask < 1<<size; mask++ {
						rows := make([]row, size)
						var want []parquet.Value
						for i := range rows {
							if mask&(1<<i) != 0 {
								value := int32(11 * (i + 1))
								rows[i].Optional = &value
							}
							rows[i].Repeated = []element{{rows[i].Optional}, {rows[i].Optional}}
							for _, v := range schema.Deconstruct(nil, &rows[i]) {
								if v.Column() == column {
									want = append(want, v)
								}
							}
						}
						var columns []parquet.ColumnBuffer
						if api == "Buffer" {
							buf := parquet.NewBuffer(schema)
							for i := range rows {
								if err := buf.Write(&rows[i]); err != nil {
									t.Fatal(err)
								}
							}
							columns = buf.ColumnBuffers()
						} else {
							buf := parquet.NewGenericBuffer[row]()
							if _, err := buf.Write(rows); err != nil {
								t.Fatal(err)
							}
							columns = buf.ColumnBuffers()
						}
						for offset := 0; offset < len(want); offset++ {
							for length := 0; length <= len(want)+1; length++ {
								sentinel := parquet.Int32Value(-1).Level(0, 0, column)
								values := make([]parquet.Value, length+1)
								for i := range values {
									values[i] = sentinel
								}
								var n int
								var err error
								func() {
									defer func() {
										if p := recover(); p != nil {
											t.Fatalf("size=%d mask=%b offset=%d length=%d: ReadValuesAt panicked: %v", size, mask, offset, length, p)
										}
									}()
									n, err = columns[column].ReadValuesAt(values[:length], int64(offset))
								}()
								count := min(length, len(want)-offset)
								if n != count || err != nil {
									t.Fatalf("size=%d mask=%b offset=%d length=%d: read (%d, %v), want (%d, nil)", size, mask, offset, length, n, err, count)
								}
								for i, got := range values {
									expected := sentinel
									if i < count {
										expected = want[offset+i]
									}
									if !reflect.DeepEqual(got, expected) {
										t.Fatalf("size=%d mask=%b offset=%d length=%d value[%d]: got %#v, want %#v", size, mask, offset, length, i, got, expected)
									}
								}
							}
						}
					}
				}
			})
		}
	}
}

func TestOptionalReadValuesAtShapes(t *testing.T) {
	type inner struct {
		Name *string
	}
	type row struct {
		Nested *inner
		Flag   *bool
		Name   *string `parquet:"name,dict,optional"`
		Fixed  *[8]byte
	}
	present := "here"
	empty := ""
	fixed := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	flag := true
	rows := []row{
		{Nested: &inner{Name: &present}, Flag: &flag, Name: &present, Fixed: &fixed},
		{},
		{Nested: &inner{}, Name: &empty},
		{Nested: &inner{Name: &present}, Flag: &flag, Name: &present, Fixed: &fixed},
	}
	schema := parquet.SchemaOf(new(row))
	buf := parquet.NewGenericBuffer[row]()
	if _, err := buf.Write(rows); err != nil {
		t.Fatal(err)
	}
	columns := buf.ColumnBuffers()
	for column := range columns {
		var want []parquet.Value
		for i := range rows {
			for _, v := range schema.Deconstruct(nil, &rows[i]) {
				if v.Column() == column {
					want = append(want, v)
				}
			}
		}
		got := make([]parquet.Value, len(want))
		n, err := columns[column].ReadValuesAt(got, 0)
		if err != nil || n != len(want) {
			t.Fatalf("column %d: read (%d,%v), want %d", column, n, err, len(want))
		}
		for i := range got {
			if !sameReadValue(got[i], want[i]) {
				t.Fatalf("column %d value %d\ngot  %#v\nwant %#v", column, i, got[i], want[i])
			}
		}
		if len(want) < 2 {
			continue
		}
		tail := make([]parquet.Value, len(want)-1)
		n, err = columns[column].ReadValuesAt(tail, 1)
		if err != nil || n != len(tail) {
			t.Fatalf("column %d tail: n=%d err=%v", column, n, err)
		}
		for i := range tail {
			if !sameReadValue(tail[i], want[1+i]) {
				t.Fatalf("column %d tail value %d\ngot  %#v\nwant %#v", column, i, tail[i], want[1+i])
			}
		}
	}
}

func sameReadValue(a, b parquet.Value) bool {
	if a.Kind() != b.Kind() || a.DefinitionLevel() != b.DefinitionLevel() || a.RepetitionLevel() != b.RepetitionLevel() || a.Column() != b.Column() || a.IsNull() != b.IsNull() {
		return false
	}
	if a.IsNull() {
		return true
	}
	switch a.Kind() {
	case parquet.Boolean:
		return a.Boolean() == b.Boolean()
	case parquet.Int32:
		return a.Int32() == b.Int32()
	case parquet.Int64:
		return a.Int64() == b.Int64()
	case parquet.Float:
		return a.Float() == b.Float()
	case parquet.Double:
		return a.Double() == b.Double()
	case parquet.ByteArray, parquet.FixedLenByteArray:
		return bytes.Equal(a.ByteArray(), b.ByteArray())
	default:
		return reflect.DeepEqual(a, b)
	}
}

func BenchmarkBufferReadValuesAt(b *testing.B) {
	type row struct {
		Optional *int32
		Repeated []int32
	}
	rows := make([]row, 100_000)
	for i := range rows {
		value := int32(i)
		rows[i] = row{Optional: &value, Repeated: []int32{value}}
	}
	buf := parquet.NewGenericBuffer[row]()
	if _, err := buf.Write(rows); err != nil {
		b.Fatal(err)
	}
	for column, name := range []string{"optional", "repeated"} {
		for _, mode := range []string{"whole-column", "tail"} {
			b.Run(name+"/"+mode, func(b *testing.B) {
				col := buf.ColumnBuffers()[column]
				length := int(col.NumValues())
				if mode == "tail" {
					length = 1024
				}
				values := make([]parquet.Value, length)
				offset := col.NumValues() - int64(length)
				b.ReportAllocs()
				for b.Loop() {
					if n, err := col.ReadValuesAt(values, offset); n != len(values) || err != nil {
						b.Fatalf("read (%d,%v)", n, err)
					}
				}
			})
		}
	}
}

func TestBufferReadValuesAtReordered(t *testing.T) {
	type element struct{ Value *int32 }
	type group struct{ Values []int64 }
	type row struct {
		Key      int64
		Optional *element
		Name     *string `parquet:",dict"`
		Values   []element
		Words    []string `parquet:",dict"`
		Groups   []group
	}
	x, y := int32(10), int32(20)
	name, empty := "name", ""
	rows := []row{
		{Key: 4, Optional: &element{&y}, Name: &name, Values: []element{{&y}, {}, {&x}}, Words: []string{"four", ""}, Groups: []group{{[]int64{40, 41}}, {}}},
		{Key: 1},
		{Key: 3, Optional: &element{}, Name: &empty, Values: []element{{}, {&x}}, Words: []string{"three"}, Groups: []group{{}, {[]int64{30}}}},
		{Key: 2, Optional: &element{&x}, Values: []element{{}}, Words: []string{"", "two"}, Groups: []group{{[]int64{20, 21, 22}}}},
	}
	schema := parquet.SchemaOf(new(row))
	for _, api := range []string{"Buffer", "GenericBuffer"} {
		for _, order := range []string{"written", "ascending", "descending"} {
			t.Run(api+"/"+order, func(t *testing.T) {
				var buf interface {
					sort.Interface
					ColumnBuffers() []parquet.ColumnBuffer
				}
				config := parquet.SortingRowGroupConfig(parquet.SortingColumns(parquet.Ascending("Key")))
				if api == "Buffer" {
					b := parquet.NewBuffer(schema, config)
					for i := range rows {
						if err := b.Write(&rows[i]); err != nil {
							t.Fatal(err)
						}
					}
					buf = b
				} else {
					b := parquet.NewGenericBuffer[row](config)
					if _, err := b.Write(rows); err != nil {
						t.Fatal(err)
					}
					buf = b
				}
				expected := slices.Clone(rows)
				if order != "written" {
					direction := 1
					if order == "descending" {
						direction = -1
						sort.Sort(sort.Reverse(buf))
					} else {
						sort.Sort(buf)
					}
					slices.SortFunc(expected, func(a, b row) int { return direction * int(a.Key-b.Key) })
				}
				want := make([][]parquet.Value, len(buf.ColumnBuffers()))
				for i := range expected {
					for _, v := range schema.Deconstruct(nil, &expected[i]) {
						want[v.Column()] = append(want[v.Column()], v)
					}
				}
				columns := buf.ColumnBuffers()
				// Parallel readers must not materialize a page on the shared buffer.
				t.Run("readers", func(t *testing.T) {
					for range 2 {
						t.Run("read", func(t *testing.T) {
							t.Parallel()
							for column, col := range buf.ColumnBuffers() {
								if column == 0 {
									continue // The required sorting key is not repeated.
								}
								for offset := -1; offset <= len(want[column])+1; offset++ {
									for length := 0; length <= len(want[column])+1; length++ {
										sentinel := parquet.Int32Value(-1)
										values := make([]parquet.Value, length+1)
										for i := range values {
											values[i] = sentinel
										}
										n, err := col.ReadValuesAt(values[:length], int64(offset))
										count := 0
										switch {
										case offset < 0:
											if err == nil || err == io.EOF {
												t.Fatalf("ReadValuesAt negative offset: %v", err)
											}
										case offset >= len(want[column]):
											if err != io.EOF {
												t.Fatalf("ReadValuesAt end offset: %v", err)
											}
										default:
											count = min(length, len(want[column])-offset)
											if err != nil {
												t.Fatalf("ReadValuesAt: %v", err)
											}
										}
										if n != count {
											t.Fatalf("ReadValuesAt count: got %d, want %d", n, count)
										}
										for i, got := range values {
											expected := sentinel
											if i < count {
												expected = want[column][offset+i]
											}
											if !sameReadValue(got, expected) {
												t.Fatalf("ReadValuesAt column=%d offset=%d length=%d value=%d: got %#v, want %#v", column, offset, length, i, got, expected)
											}
										}
									}
								}
							}
						})
					}
				})
				for column, col := range columns {
					values := make([]parquet.Value, len(want[column]))
					if n, err := col.Page().Values().ReadValues(values); n != len(values) || (err != nil && err != io.EOF) {
						t.Fatalf("page read: n=%d err=%v", n, err)
					}
					for i, got := range values {
						if !sameReadValue(got, want[column][i]) {
							t.Fatalf("page column=%d value=%d: got %#v, want %#v", column, i, got, want[column][i])
						}
					}
				}
			})
		}
	}
}

// reorderedStateElem is one optional element of a repeated list.
type reorderedStateElem struct {
	V *int32
}

// reorderedStateRow is the row used to exercise deferred ordering. It holds
// the column shapes ReadValuesAt treats differently: a required sort key, an
// optional scalar, a dictionary string, a repeated list with null elements,
// repeated strings, and a nested repeated group.
type reorderedStateRow struct {
	Key   int64
	Opt   *int64
	Name  *string `parquet:",dict"`
	List  []reorderedStateElem
	Strs  []string
	Inner []struct {
		X []int32
	}
}

// reorderedStateBuffer is the subset of Buffer and GenericBuffer used to
// reorder rows and read them back.
type reorderedStateBuffer interface {
	sort.Interface
	ColumnBuffers() []parquet.ColumnBuffer
	Reset()
	NumRows() int64
}

// TestBufferReadValuesAtReorderedStates checks reads against Clone().Page
// after every transition that changes deferred row ordering.
func TestBufferReadValuesAtReorderedStates(t *testing.T) {
	schema := parquet.SchemaOf(new(reorderedStateRow))
	plainRequired := reorderedStatePlainRequired(t, schema)
	const trials = 4
	sizes := []int{0, 1, 2, 3, 7, 25}
	for _, api := range []string{"Buffer", "GenericBuffer"} {
		for _, order := range []string{"unsorted", "ascending", "descending"} {
			t.Run(api+"/"+order, func(t *testing.T) {
				t.Parallel()
				rng := rand.New(rand.NewSource(881))
				for trial := range trials {
					for _, n := range sizes {
						runReorderedStateTrial(t, schema, plainRequired, api, order, rng, trial, n)
					}
				}
			})
		}
	}
}

func reorderedStatePlainRequired(t *testing.T, schema *parquet.Schema) []bool {
	t.Helper()
	assertLevels := func(path []string, rep, def int) {
		t.Helper()
		leaf, ok := schema.Lookup(path...)
		if !ok {
			t.Fatalf("missing column %q", strings.Join(path, "."))
		}
		if leaf.MaxRepetitionLevel != rep || leaf.MaxDefinitionLevel != def {
			t.Fatalf("column %q levels rep=%d def=%d, want rep=%d def=%d", strings.Join(path, "."), leaf.MaxRepetitionLevel, leaf.MaxDefinitionLevel, rep, def)
		}
	}
	assertLevels([]string{"Key"}, 0, 0)
	assertLevels([]string{"Opt"}, 0, 1)
	assertLevels([]string{"Name"}, 0, 1)
	assertLevels([]string{"List", "V"}, 1, 2)
	assertLevels([]string{"Strs"}, 1, 1)
	assertLevels([]string{"Inner", "X"}, 2, 2)

	name, _ := schema.Lookup("Name")
	strs, _ := schema.Lookup("Strs")
	probe := parquet.NewGenericBuffer[reorderedStateRow]()
	columns := probe.ColumnBuffers()
	if columns[name.ColumnIndex].Dictionary() == nil {
		t.Fatal("Name column is not dictionary encoded")
	}
	if columns[strs.ColumnIndex].Dictionary() != nil {
		t.Fatal("Strs column is dictionary encoded")
	}

	paths := schema.Columns()
	plainRequired := make([]bool, len(paths))
	required := 0
	for i, path := range paths {
		leaf, ok := schema.Lookup(path...)
		if !ok {
			t.Fatalf("missing column %q", strings.Join(path, "."))
		}
		plainRequired[i] = leaf.MaxDefinitionLevel == 0 && leaf.MaxRepetitionLevel == 0
		if plainRequired[i] {
			required++
			if strings.Join(path, ".") != "Key" {
				t.Fatalf("plain required column %q", strings.Join(path, "."))
			}
		}
	}
	if required != 1 || len(plainRequired) != len(columns) {
		t.Fatalf("plain required columns = %d, columns = %d", required, len(columns))
	}
	return plainRequired
}

func runReorderedStateTrial(t *testing.T, schema *parquet.Schema, plainRequired []bool, api, order string, rng *rand.Rand, trial, n int) {
	buf := newReorderedStateBuffer(schema, api)
	where := func(state string) string {
		return fmt.Sprintf("trial=%d state=%s rows=%d", trial, state, buf.NumRows())
	}
	rows := randomReorderedStateRows(rng, n)
	if n >= 2 && order != "unsorted" {
		forceReorderedStateDisorder(rows, order == "descending")
	}
	anchorReorderedStateRows(rows)
	writeReorderedStateRows(t, api, buf, rows)
	if got, want := buf.NumRows(), int64(n); got != want {
		t.Fatalf("%s: NumRows=%d, want %d", where("written"), got, want)
	}
	if order != "unsorted" {
		var before []parquet.Value
		if n >= 2 {
			before = reorderedStateColumnValues(t, buf.ColumnBuffers()[0])
		}
		sortReorderedStateBuffer(buf, order)
		if n >= 2 && sameReorderedStateValues(before, reorderedStateColumnValues(t, buf.ColumnBuffers()[0])) {
			t.Fatalf("%s: sort left key order unchanged", where("sorted"))
		}
	}
	initial := "sorted"
	if order == "unsorted" {
		initial = "written"
	}
	checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where(initial))

	// An empty write leaves the row count and column values unchanged.
	beforeRows := buf.NumRows()
	beforeValues := snapshotReorderedStateColumns(t, buf.ColumnBuffers())
	writeReorderedStateRows(t, api, buf, []reorderedStateRow{})
	if buf.NumRows() != beforeRows {
		t.Fatalf("%s: zero-row write changed NumRows from %d to %d", where("write-zero"), beforeRows, buf.NumRows())
	}
	compareReorderedStateSnapshots(t, where("write-zero"), beforeValues, snapshotReorderedStateColumns(t, buf.ColumnBuffers()))
	checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where("write-zero"))

	more := randomReorderedStateRows(rng, 3)
	switch {
	case n == 0 && order != "unsorted":
		forceReorderedStateDisorder(more, order == "descending")
	case order == "ascending":
		more[0].Key = -1_000_000
	case order == "descending":
		more[0].Key = 1_000_000
	}
	anchorReorderedStateRows(more)
	writeReorderedStateRows(t, api, buf, more)
	if got, want := buf.NumRows(), beforeRows+int64(len(more)); got != want {
		t.Fatalf("%s: NumRows=%d, want %d", where("write-after-sort"), got, want)
	}
	checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where("write-after-sort"))

	if order != "unsorted" {
		// Fewer than two rows cannot be swapped, so establish deferred ordering
		// now that the appended rows exist, then sort once more.
		if n < 2 {
			sortReorderedStateBuffer(buf, order)
			checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where("sorted-after-append"))
		}
		before := reorderedStateColumnValues(t, buf.ColumnBuffers()[0])
		if order == "ascending" {
			sort.Sort(sort.Reverse(buf))
		} else {
			sort.Sort(buf)
		}
		after := reorderedStateColumnValues(t, buf.ColumnBuffers()[0])
		if sameReorderedStateValues(before, after) {
			t.Fatalf("%s: second sort left key order unchanged", where("resorted"))
		}
		checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where("resorted"))
	}

	cols := buf.ColumnBuffers()
	clones := make([]parquet.ColumnBuffer, len(cols))
	for i, col := range cols {
		clones[i] = col.Clone()
	}
	checkReorderedStateReads(t, clones, plainRequired, where("clone"))
	checkReorderedStateReads(t, cols, plainRequired, where("clone-source"))

	for _, col := range cols {
		col.Page()
	}
	checkReorderedStateReads(t, cols, plainRequired, where("after-page"))

	if order != "unsorted" {
		sortReorderedStateBuffer(buf, order)
	}
	buf.Reset()
	if buf.NumRows() != 0 {
		t.Fatalf("%s: Reset left %d rows", where("reset-empty"), buf.NumRows())
	}
	for i, col := range buf.ColumnBuffers() {
		if col.NumValues() != 0 || col.Len() != 0 {
			t.Fatalf("%s: column %d Reset left values=%d len=%d", where("reset-empty"), i, col.NumValues(), col.Len())
		}
	}
	checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where("reset-empty"))

	rewritten := randomReorderedStateRows(rng, n)
	anchorReorderedStateRows(rewritten)
	writeReorderedStateRows(t, api, buf, rewritten)
	if got, want := buf.NumRows(), int64(n); got != want {
		t.Fatalf("%s: NumRows=%d, want %d", where("reset-write"), got, want)
	}
	checkReorderedStateReads(t, buf.ColumnBuffers(), plainRequired, where("reset-write"))
}

func newReorderedStateBuffer(schema *parquet.Schema, api string) reorderedStateBuffer {
	config := parquet.SortingRowGroupConfig(parquet.SortingColumns(parquet.Ascending("Key")))
	switch api {
	case "Buffer":
		return parquet.NewBuffer(schema, config)
	case "GenericBuffer":
		return parquet.NewGenericBuffer[reorderedStateRow](config)
	default:
		panic("unknown buffer api " + api)
	}
}

func sortReorderedStateBuffer(buf reorderedStateBuffer, order string) {
	switch order {
	case "ascending":
		sort.Sort(buf)
	case "descending":
		sort.Sort(sort.Reverse(buf))
	default:
		panic("cannot sort order " + order)
	}
}

func writeReorderedStateRows(t *testing.T, api string, buf reorderedStateBuffer, rows []reorderedStateRow) {
	t.Helper()
	switch api {
	case "Buffer":
		b := buf.(*parquet.Buffer)
		for i := range rows {
			if err := b.Write(&rows[i]); err != nil {
				t.Fatal(err)
			}
		}
	case "GenericBuffer":
		n, err := buf.(*parquet.GenericBuffer[reorderedStateRow]).Write(rows)
		if err != nil || n != len(rows) {
			t.Fatalf("write: n=%d err=%v", n, err)
		}
	default:
		t.Fatalf("unknown buffer api %s", api)
	}
}

func randomReorderedStateRows(rng *rand.Rand, n int) []reorderedStateRow {
	names := []string{"a", "bb", ""}
	words := []string{"x", "", "yyy"}
	rows := make([]reorderedStateRow, n)
	for i := range rows {
		rows[i].Key = int64(rng.Intn(5))
		if rng.Intn(2) == 0 {
			v := int64(i)
			rows[i].Opt = &v
		}
		if rng.Intn(3) == 0 {
			s := names[rng.Intn(len(names))]
			rows[i].Name = &s
		}
		for k := rng.Intn(4); k > 0; k-- {
			var elem reorderedStateElem
			if rng.Intn(2) == 0 {
				v := int32(rng.Intn(100))
				elem.V = &v
			}
			rows[i].List = append(rows[i].List, elem)
		}
		for k := rng.Intn(3); k > 0; k-- {
			rows[i].Strs = append(rows[i].Strs, words[rng.Intn(len(words))])
		}
		for k := rng.Intn(3); k > 0; k-- {
			var inner struct{ X []int32 }
			for m := rng.Intn(3); m > 0; m-- {
				inner.X = append(inner.X, int32(rng.Intn(9)))
			}
			rows[i].Inner = append(rows[i].Inner, inner)
		}
	}
	return rows
}

// anchorReorderedStateRows gives every row a distinct dictionary string and a
// distinct repeated value. A sort that ignores deferred ordering then cannot
// return the same column values.
func anchorReorderedStateRows(rows []reorderedStateRow) {
	for i := range rows {
		name := fmt.Sprintf("row-%d", i)
		rows[i].Name = &name
		value := int32(1_000 + i)
		rows[i].List = append(rows[i].List, reorderedStateElem{V: &value})
		rows[i].Strs = append(rows[i].Strs, name)
		rows[i].Inner = append(rows[i].Inner, struct{ X []int32 }{X: []int32{value}})
	}
}

// forceReorderedStateDisorder puts a key at index 0 that belongs at the other
// end, so sort.Sort has to exchange rows and set deferred ordering.
func forceReorderedStateDisorder(rows []reorderedStateRow, descending bool) {
	if len(rows) < 2 {
		return
	}
	if descending {
		minKey := rows[0].Key
		for i := 1; i < len(rows); i++ {
			if rows[i].Key < minKey {
				minKey = rows[i].Key
			}
		}
		rows[0].Key = minKey - 1
		return
	}
	maxKey := rows[0].Key
	for i := 1; i < len(rows); i++ {
		if rows[i].Key > maxKey {
			maxKey = rows[i].Key
		}
	}
	rows[0].Key = maxKey + 1
}

func checkReorderedStateReads(t *testing.T, cols []parquet.ColumnBuffer, plainRequired []bool, where string) {
	t.Helper()
	if len(cols) != len(plainRequired) {
		t.Fatalf("%s: %d columns, want %d", where, len(cols), len(plainRequired))
	}
	for ci, col := range cols {
		want := reorderedStatePageValues(t, col, where, ci)
		n := len(want)
		scratch := make([]parquet.Value, n+2)
		sentinel := parquet.Int32Value(-1).Level(0, 0, ci)
		for off := 0; off <= n; off++ {
			remain := n - off
			for ln := 0; ln <= remain+1; ln++ {
				buf := scratch[:ln+1]
				for i := range buf {
					buf[i] = sentinel
				}
				var readN int
				var err error
				func() {
					defer func() {
						if p := recover(); p != nil {
							t.Fatalf("%s col %d off=%d ln=%d: ReadValuesAt panicked: %v", where, ci, off, ln, p)
						}
					}()
					readN, err = col.ReadValuesAt(buf[:ln], int64(off))
				}()
				switch {
				case off == n:
					if readN != 0 || err != io.EOF {
						t.Fatalf("%s col %d off=%d ln=%d: got (%d, %v), want (0, EOF)", where, ci, off, ln, readN, err)
					}
				case plainRequired[ci] && ln > remain:
					if readN != remain || err != io.EOF {
						t.Fatalf("%s col %d off=%d ln=%d: got (%d, %v), want (%d, EOF)", where, ci, off, ln, readN, err, remain)
					}
				default:
					wantN := min(ln, remain)
					if readN != wantN || err != nil {
						t.Fatalf("%s col %d off=%d ln=%d: got (%d, %v), want (%d, nil)", where, ci, off, ln, readN, err, wantN)
					}
				}
				for i := 0; i < readN; i++ {
					if !sameReadValue(buf[i], want[off+i]) {
						t.Fatalf("%s col %d off=%d ln=%d i=%d:\ngot  %#v\nwant %#v", where, ci, off, ln, i, buf[i], want[off+i])
					}
				}
				for i := readN; i < len(buf); i++ {
					if !sameReadValue(buf[i], sentinel) {
						t.Fatalf("%s col %d off=%d ln=%d: value %d overwritten: %#v", where, ci, off, ln, i, buf[i])
					}
				}
			}
		}
	}
}

func reorderedStatePageValues(t *testing.T, col parquet.ColumnBuffer, where string, column int) []parquet.Value {
	t.Helper()
	n := int(col.NumValues())
	want := make([]parquet.Value, n)
	readN, err := col.Clone().Page().Values().ReadValues(want)
	if readN != n || (err != nil && err != io.EOF) {
		t.Fatalf("%s col %d: clone page read (%d, %v), want %d values", where, column, readN, err, n)
	}
	for i := range want {
		want[i] = want[i].Clone()
	}
	return want
}

func reorderedStateColumnValues(t *testing.T, col parquet.ColumnBuffer) []parquet.Value {
	t.Helper()
	n := int(col.NumValues())
	if n == 0 {
		readN, err := col.ReadValuesAt(nil, 0)
		if readN != 0 || err != io.EOF {
			t.Fatalf("empty column read: n=%d err=%v", readN, err)
		}
		return nil
	}
	got := make([]parquet.Value, n)
	readN, err := col.ReadValuesAt(got, 0)
	if readN != n || err != nil {
		t.Fatalf("column read: n=%d err=%v", readN, err)
	}
	for i := range got {
		got[i] = got[i].Clone()
	}
	return got
}

func snapshotReorderedStateColumns(t *testing.T, cols []parquet.ColumnBuffer) [][]parquet.Value {
	t.Helper()
	out := make([][]parquet.Value, len(cols))
	for i, col := range cols {
		out[i] = reorderedStateColumnValues(t, col)
	}
	return out
}

func compareReorderedStateSnapshots(t *testing.T, where string, before, after [][]parquet.Value) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s: snapshot columns %d then %d", where, len(before), len(after))
	}
	for i := range before {
		if len(before[i]) != len(after[i]) {
			t.Fatalf("%s: column %d values %d then %d", where, i, len(before[i]), len(after[i]))
		}
		for j := range before[i] {
			if !sameReadValue(before[i][j], after[i][j]) {
				t.Fatalf("%s: column %d value %d changed\nbefore %#v\nafter  %#v", where, i, j, before[i][j], after[i][j])
			}
		}
	}
}

func sameReorderedStateValues(a, b []parquet.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameReadValue(a[i], b[i]) {
			return false
		}
	}
	return true
}
