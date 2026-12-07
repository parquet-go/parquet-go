package parquet

import (
	"bytes"
	"encoding/binary"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go/deprecated"
)

func TestPromotedFieldsKeepDistinctColumnNames(t *testing.T) {
	t.Run("renamed", func(t *testing.T) {
		type renamedInner struct {
			X int64 `parquet:"inner_x"`
		}
		type row struct {
			renamedInner
			X int64 `parquet:"outer_x"`
		}
		assertColumnPaths(t, row{}, []string{"inner_x", "outer_x"})
		in := row{renamedInner: renamedInner{X: 2}, X: 4}
		for _, got := range roundTripBoth(t, []row{in}) {
			if got[0].X != 4 || got[0].renamedInner.X != 2 {
				t.Fatalf("got %+v", got[0])
			}
		}
	})

	t.Run("tagged id", func(t *testing.T) {
		type tagInner struct {
			ID int64 `parquet:"id"`
		}
		type row struct {
			tagInner
			ID int64 `parquet:"id2"`
		}
		assertColumnPaths(t, row{}, []string{"id", "id2"})
		in := row{tagInner: tagInner{ID: 2}, ID: 4}
		for _, got := range roundTripBoth(t, []row{in}) {
			if got[0].ID != 4 || got[0].tagInner.ID != 2 {
				t.Fatalf("got %+v", got[0])
			}
		}
	})
}

func TestColumnNameDominance(t *testing.T) {
	t.Run("shallower wins", func(t *testing.T) {
		type inner struct {
			X int64 `parquet:"x"`
		}
		type row struct {
			inner
			X int64 `parquet:"x"`
		}
		assertColumnPaths(t, row{}, []string{"x"})
		in := row{inner: inner{X: 2}, X: 4}
		for _, got := range roundTripBoth(t, []row{in}) {
			if got[0].X != 4 || got[0].inner.X != 0 {
				t.Fatalf("got %+v", got[0])
			}
		}
	})

	t.Run("tagged wins at the same depth", func(t *testing.T) {
		type tagged struct {
			V int64 `parquet:"V"`
		}
		type plain struct {
			V int64
		}
		type row struct {
			tagged
			plain
		}
		assertColumnPaths(t, row{}, []string{"V"})
		in := row{tagged: tagged{V: 2}, plain: plain{V: 9}}
		for _, got := range roundTripBoth(t, []row{in}) {
			if got[0].tagged.V != 2 || got[0].plain.V != 0 {
				t.Fatalf("got tagged %d plain %d", got[0].tagged.V, got[0].plain.V)
			}
		}

		type alsoTagged struct {
			W int64 `parquet:"v"`
		}
		type left struct {
			V int64 `parquet:"v"`
		}
		type clash struct {
			left
			alsoTagged
		}
		assertColumnPaths(t, clash{}, nil)
	})

	t.Run("untagged tie is dropped", func(t *testing.T) {
		type left struct{ V int64 }
		type right struct{ V int64 }
		type row struct {
			left
			right
			Y int64
		}
		assertColumnPaths(t, row{}, []string{"Y"})
	})
}

func TestSchemaColumnsForShapesMainAccepted(t *testing.T) {
	type inner struct {
		A int64 `parquet:"a"`
		B int64 `parquet:"b"`
	}
	type nested struct {
		inner
		C int64 `parquet:"c"`
	}
	cases := []struct {
		name  string
		model any
		paths []string
	}{
		{name: "plain", model: struct {
			A int64 `parquet:"a"`
			B int64 `parquet:"b"`
		}{}, paths: []string{"a", "b"}},
		{name: "embed distinct", model: struct {
			inner
			C int64 `parquet:"c"`
		}{}, paths: []string{"a", "b", "c"}},
		{name: "nested embed", model: nested{}, paths: []string{"a", "b", "c"}},
		{name: "optional and list", model: struct {
			N *int64  `parquet:"n,optional"`
			L []int64 `parquet:"l,list"`
		}{}, paths: []string{"n", "l.list.element"}},
		{name: "renamed embed", model: struct {
			inner `parquet:"ignored"`
			X     int64 `parquet:"x"`
		}{}, paths: []string{"a", "b", "x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertColumnPaths(t, tc.model, tc.paths)
		})
	}
}

func TestRequiredDecimalPointerBigFloat(t *testing.T) {
	type writeRow struct {
		Dec [9]byte `parquet:"Dec,decimal(2:20)"`
	}
	var raw [9]byte
	binary.BigEndian.PutUint64(raw[1:], 123)
	data := writeGeneric(t, []writeRow{{Dec: raw}})

	type readRow struct {
		Dec *big.Float
	}
	got := readWithFileSchema[readRow](t, data)
	if len(got) != 1 || got[0].Dec == nil {
		t.Fatalf("got %#v", got)
	}
	if text := got[0].Dec.Text('f', 2); text != "1.23" {
		t.Fatalf("Dec = %s, want 1.23", text)
	}
}

func TestRequiredDecimalPointerScaled(t *testing.T) {
	schema := NewSchema("row", Group{"V": Decimal(2, 18, Int64Type)})
	type written struct {
		V int64
	}
	var buf bytes.Buffer
	w := NewGenericWriter[written](&buf, schema)
	if _, err := w.Write([]written{{V: 123}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()

	type readInt struct {
		V *int64
	}
	ints := readWithFileSchema[readInt](t, data)
	if len(ints) != 1 || ints[0].V == nil || *ints[0].V != 123 {
		t.Fatalf("int64 %#v", ints)
	}

	type readFloat struct {
		V *float64
	}
	floats := readWithFileSchema[readFloat](t, data)
	if len(floats) != 1 || floats[0].V == nil || *floats[0].V != 1.23 {
		t.Fatalf("float64 %#v", floats)
	}
}

func TestRequiredTimePointerDuration(t *testing.T) {
	schema := NewSchema("row", Group{"V": Time(Microsecond)})
	type written struct {
		V int64
	}
	var buf bytes.Buffer
	w := NewGenericWriter[written](&buf, schema)
	if _, err := w.Write([]written{{V: 1_500_000}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	type read struct {
		V *time.Duration
	}
	got := readWithFileSchema[read](t, buf.Bytes())
	want := 1500 * time.Millisecond
	if len(got) != 1 || got[0].V == nil || *got[0].V != want {
		t.Fatalf("got %#v, want %s", got, want)
	}
}

func TestRequiredIntervalPointer(t *testing.T) {
	var raw [12]byte
	binary.LittleEndian.PutUint32(raw[0:4], 2)
	binary.LittleEndian.PutUint32(raw[4:8], 3)
	binary.LittleEndian.PutUint32(raw[8:12], 4)
	schema := NewSchema("row", Group{"V": IntervalNode()})
	type written struct {
		V [12]byte
	}
	var buf bytes.Buffer
	w := NewGenericWriter[written](&buf, schema)
	if _, err := w.Write([]written{{V: raw}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	type read struct {
		V *Interval
	}
	got := readWithFileSchema[read](t, buf.Bytes())
	if len(got) != 1 || got[0].V == nil || *got[0].V != (Interval{Months: 2, Days: 3, Milliseconds: 4}) {
		t.Fatalf("got %#v", got)
	}
}

func TestPrimitivePointerLeafAssign(t *testing.T) {
	type written struct {
		B   bool
		I32 int32
		U32 uint32
		I64 int64
		U64 uint64
		F32 float32
		F64 float64
		I96 deprecated.Int96
	}
	type read struct {
		B   *bool
		I32 *int32
		U32 *uint32
		I64 *int64
		U64 *uint64
		F32 *float32
		F64 *float64
		I96 *deprecated.Int96
	}
	in := written{
		B: true, I32: 3, U32: 4, I64: 5, U64: 6,
		F32: 1.5, F64: 2.5, I96: deprecated.Int96{0, 0, 7},
	}
	data := writeGeneric(t, []written{in, {}})
	got := readWithFileSchema[read](t, data)
	if len(got) != 2 {
		t.Fatalf("rows %d", len(got))
	}
	g := got[0]
	if g.B == nil || !*g.B || g.I32 == nil || *g.I32 != 3 || g.U32 == nil || *g.U32 != 4 ||
		g.I64 == nil || *g.I64 != 5 || g.U64 == nil || *g.U64 != 6 ||
		g.F32 == nil || *g.F32 != in.F32 || g.F64 == nil || *g.F64 != in.F64 ||
		g.I96 == nil || *g.I96 != in.I96 {
		t.Fatalf("values %+v", g)
	}
	z := got[1]
	if z.B == nil || *z.B || z.I32 == nil || *z.I32 != 0 || z.U32 == nil || *z.U32 != 0 ||
		z.I64 == nil || *z.I64 != 0 || z.U64 == nil || *z.U64 != 0 ||
		z.F32 == nil || *z.F32 != 0 || z.F64 == nil || *z.F64 != 0 ||
		z.I96 == nil || *z.I96 != (deprecated.Int96{}) {
		t.Fatalf("zeros %+v", z)
	}

	t.Run("float16 pointer", func(t *testing.T) {
		one := [2]byte{0x00, 0x3C}
		type written struct {
			V [2]byte
		}
		type read struct {
			V *[2]byte
		}
		schema := NewSchema("row", Group{"V": Leaf(float16Type{})})
		var buf bytes.Buffer
		w := NewGenericWriter[written](&buf, schema)
		if _, err := w.Write([]written{{V: one}, {}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got := readWithFileSchema[read](t, buf.Bytes())
		if len(got) != 2 || got[0].V == nil || *got[0].V != one || got[1].V == nil || *got[1].V != ([2]byte{}) {
			t.Fatalf("got %#v", got)
		}
	})
}

func readWithFileSchema[T any](t *testing.T, data []byte) []T {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := Read[T](bytes.NewReader(data), int64(len(data)), &ReaderConfig{Schema: f.Schema()})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestNilTimePointerEncodesZeroTime(t *testing.T) {
	type row struct {
		T []*time.Time
	}
	want := time.Time{}.UnixNano()
	zero := time.Time{}
	deconstructed := SchemaOf(row{}).Deconstruct(nil, row{T: []*time.Time{nil, &zero}})
	if len(deconstructed) != 2 || deconstructed[0].Int64() != want || deconstructed[1].Int64() != want {
		t.Fatalf("deconstruct %+v, want %d", deconstructed, want)
	}

	data := writeGeneric(t, []row{{T: []*time.Time{nil}}})
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
	defer pages.Close()
	page, err := pages.ReadPage()
	if err != nil {
		t.Fatal(err)
	}
	vals := make([]Value, 4)
	n, err := page.Values().ReadValues(vals)
	if n != 1 || (err != nil && err.Error() != "EOF") {
		if n != 1 {
			t.Fatalf("values %d err %v", n, err)
		}
	}
	if vals[0].Int64() != want {
		t.Fatalf("encoded %d, want %d", vals[0].Int64(), want)
	}
	got := readTypedRows[row](t, data)
	if len(got) != 1 || len(got[0].T) != 1 || got[0].T[0] == nil {
		t.Fatalf("read panicked or dropped the element: %#v", got)
	}
}

func TestRepeatedStructNilEmbeddedPointer(t *testing.T) {
	type inner struct {
		C int64
		D *int64
	}
	type outer struct {
		*inner
		E int64
	}
	type row struct {
		L []outer
	}
	in := []row{
		{},
		{L: []outer{{E: 6}}},
		{L: []outer{{inner: &inner{C: 1}, E: 7}, {E: 8}, {}}},
	}
	want := []row{
		{L: []outer{}},
		{L: []outer{{E: 6}}},
		{L: []outer{{inner: &inner{C: 1}, E: 7}, {E: 8}, {}}},
	}
	for _, got := range roundTripBoth(t, in) {
		if len(got) != len(want) {
			t.Fatalf("rows %d", len(got))
		}
		for i := range want {
			if len(got[i].L) == 0 && len(want[i].L) == 0 {
				continue
			}
			if len(got[i].L) != len(want[i].L) {
				t.Fatalf("row %d len %d want %d", i, len(got[i].L), len(want[i].L))
			}
			for j := range want[i].L {
				g, w := got[i].L[j], want[i].L[j]
				if g.E != w.E {
					t.Fatalf("row %d elem %d E %d want %d", i, j, g.E, w.E)
				}
				if (g.inner == nil) != (w.inner == nil) {
					t.Fatalf("row %d elem %d inner nil %v want %v (%+v)", i, j, g.inner == nil, w.inner == nil, g)
				}
				if w.inner != nil && (g.inner.C != w.inner.C || (g.inner.D == nil) != (w.inner.D == nil)) {
					t.Fatalf("row %d elem %d inner %+v want %+v", i, j, g.inner, w.inner)
				}
			}
		}
	}
}

func assertColumnPaths(t *testing.T, model any, want []string) {
	t.Helper()
	got := SchemaOf(model).Columns()
	var paths []string
	for _, p := range got {
		paths = append(paths, strings.Join(p, "."))
	}
	if len(paths) != len(want) {
		t.Fatalf("columns %v, want %v", paths, want)
	}
	for i := range want {
		if paths[i] != want[i] {
			t.Fatalf("columns %v, want %v", paths, want)
		}
	}
}
