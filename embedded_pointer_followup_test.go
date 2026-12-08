package parquet

import (
	"bytes"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Cycles through embedded struct pointers must not recurse forever. The
// schema is the fields that are not part of the cycle, which is how
// encoding/json treats the same shape.

type embeddedCycleNode struct {
	*embeddedCycleNode
	V int64
}

type embeddedCycleA struct {
	*embeddedCycleB
	X int64
}

type embeddedCycleB struct {
	*embeddedCycleA
	Y int64
}

type embeddedCycleC struct {
	*embeddedCycleA
	Z int64
}

func TestEmbeddedPointerCycleSchema(t *testing.T) {
	t.Run("direct", func(t *testing.T) {
		schema := SchemaOf(embeddedCycleNode{})
		if got, want := columnPaths(schema), []string{"V"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("columns %v, want %v", got, want)
		}
		rows := []embeddedCycleNode{{V: 1}, {}, {V: 3}}
		for _, got := range roundTripBoth(t, rows) {
			if len(got) != len(rows) {
				t.Fatalf("rows %d", len(got))
			}
			for i := range rows {
				if got[i].embeddedCycleNode != nil || got[i].V != rows[i].V {
					t.Fatalf("row %d: %#v", i, got[i])
				}
			}
		}
		if n := len(readTypedRows[embeddedCycleNode](t, writeGeneric(t, []embeddedCycleNode(nil)))); n != 0 {
			t.Fatalf("zero rows read %d", n)
		}
		// A destination that already points at itself must still reconstruct.
		schemaRow := schema.Deconstruct(nil, &embeddedCycleNode{V: 4})
		cyclic := &embeddedCycleNode{V: 1}
		cyclic.embeddedCycleNode = cyclic
		if err := schema.Reconstruct(cyclic, schemaRow); err != nil {
			t.Fatal(err)
		}
		if cyclic.V != 4 || cyclic.embeddedCycleNode != nil {
			t.Fatalf("%#v", cyclic)
		}
	})

	t.Run("mutual", func(t *testing.T) {
		if got, want := columnPaths(SchemaOf(embeddedCycleA{})), []string{"Y", "X"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("A columns %v, want %v", got, want)
		}
		if got, want := columnPaths(SchemaOf(embeddedCycleB{})), []string{"X", "Y"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("B columns %v, want %v", got, want)
		}
		// C embeds A, which embeds B. B's pointer back to A is already on the
		// stack, so the walk stops there.
		if got, want := columnPaths(SchemaOf(embeddedCycleC{})), []string{"Y", "X", "Z"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("C columns %v, want %v", got, want)
		}
		rows := []embeddedCycleA{{X: 1}, {embeddedCycleB: &embeddedCycleB{Y: 2}, X: 3}, {}}
		for _, got := range roundTripBoth(t, rows) {
			if len(got) != 3 || got[0].X != 1 || got[0].embeddedCycleB != nil || got[1].X != 3 || got[1].Y != 2 || got[2].embeddedCycleB != nil {
				t.Fatalf("%#v", got)
			}
		}
	})

	t.Run("diamond matches value embed", func(t *testing.T) {
		type shared struct {
			S int64
		}
		type leftV struct{ shared }
		type rightV struct{ shared }
		type outerV struct {
			leftV
			rightV
			Z int64
		}
		type leftP struct{ *shared }
		type rightP struct{ *shared }
		type outerP struct {
			*leftP
			*rightP
			Z int64
		}
		// The same struct is reached by two paths, so it is expanded twice.
		// The two S fields are tied and both omitted. A type already on the
		// stack is the only one skipped, which keeps this equal to a value embed.
		if got, want := columnPaths(SchemaOf(outerV{})), []string{"Z"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("value diamond %v", got)
		}
		if got, want := columnPaths(SchemaOf(outerP{})), []string{"Z"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("pointer diamond %v", got)
		}
	})
}

func columnPaths(schema *Schema) []string {
	cols := schema.Columns()
	out := make([]string, len(cols))
	for i, col := range cols {
		out[i] = col[len(col)-1]
	}
	return out
}

// A nil embedded pointer writes the same column values as a pointer to the
// zero struct, and reads back as nil. A non-zero promoted field reads back
// as a non-nil pointer.

type nilTimeInner struct {
	T time.Time
	M time.Time `parquet:"m,timestamp(millisecond)"`
	D time.Time `parquet:"d,date"`
	N *int64    `parquet:"n,optional"`
}

type nilTimeOuter struct {
	*nilTimeInner
	Z int64 `parquet:"z"`
}

func TestNilEmbeddedTimeMatchesZero(t *testing.T) {
	when := time.Unix(10, 0).UTC()
	five := int64(5)
	nilRows := []nilTimeOuter{
		{Z: 1},
		{},
		{Z: 4},
	}
	zeroRows := []nilTimeOuter{
		{nilTimeInner: &nilTimeInner{}, Z: 1},
		{nilTimeInner: &nilTimeInner{}},
		{nilTimeInner: &nilTimeInner{}, Z: 4},
	}
	set := nilTimeOuter{nilTimeInner: &nilTimeInner{T: when, M: when, D: when, N: &five}, Z: 9}

	t.Run("zero rows", func(t *testing.T) {
		for name, data := range map[string][]byte{
			"generic": writeGeneric[nilTimeOuter](t, nil),
			"writer":  writeReflected[nilTimeOuter](t, nil),
			"empty":   writeGeneric[nilTimeOuter](t, []nilTimeOuter{}),
		} {
			if n := len(readTypedRows[nilTimeOuter](t, data)); n != 0 {
				t.Fatalf("%s read %d rows", name, n)
			}
		}
		buf := NewGenericBuffer[nilTimeOuter]()
		if n, err := buf.Write(nil); err != nil || n != 0 || buf.NumRows() != 0 {
			t.Fatalf("buffer nil write n=%d rows=%d err=%v", n, buf.NumRows(), err)
		}
		if n, err := buf.Write([]nilTimeOuter{}); err != nil || n != 0 || buf.NumRows() != 0 {
			t.Fatalf("buffer empty write n=%d rows=%d err=%v", n, buf.NumRows(), err)
		}
	})

	t.Run("one and many", func(t *testing.T) {
		for _, n := range []int{1, len(nilRows)} {
			assertNilMatchesZero(t, nilRows[:n], zeroRows[:n])
		}
	})

	t.Run("present value", func(t *testing.T) {
		before := set
		got := readTypedRows[nilTimeOuter](t, writeGeneric(t, []nilTimeOuter{set}))
		if got[0].nilTimeInner == nil || !got[0].T.Equal(when) || !got[0].M.Equal(when) || got[0].N == nil || *got[0].N != five || got[0].Z != 9 {
			t.Fatalf("%#v", got[0])
		}
		if !got[0].D.Equal(time.Unix(int64(daysSinceUnixEpoch(when))*86400, 0).UTC()) {
			t.Fatalf("date %v", got[0].D)
		}
		if set.nilTimeInner == nil || set.T != before.T || set.N != before.N {
			t.Fatal("write mutated the input")
		}
		// A zero time.Time next to another present field stays on the pointer.
		// Its nanosecond column is the zero time encoding, which does not
		// round-trip through time.Unix.
		beside := nilTimeOuter{nilTimeInner: &nilTimeInner{N: &five}, Z: 1}
		got = readTypedRows[nilTimeOuter](t, writeGeneric(t, []nilTimeOuter{beside}))
		if got[0].nilTimeInner == nil || got[0].N == nil || *got[0].N != five || got[0].T.UnixNano() != (time.Time{}).UnixNano() {
			t.Fatalf("zero time beside a value: %#v", got[0])
		}
		// Epoch is a real timestamp, not the zero time.Time encoding.
		epoch := nilTimeOuter{nilTimeInner: &nilTimeInner{T: time.Unix(0, 0).UTC()}, Z: 1}
		got = readTypedRows[nilTimeOuter](t, writeGeneric(t, []nilTimeOuter{epoch}))
		if got[0].nilTimeInner == nil || !got[0].T.Equal(time.Unix(0, 0).UTC()) {
			t.Fatalf("epoch read %#v", got[0])
		}
	})

	t.Run("nested zero time", func(t *testing.T) {
		type embeddedClock struct {
			T time.Time
		}
		type namedClock struct {
			Box struct {
				T time.Time
			}
		}
		type deepClock struct {
			Mid struct {
				embeddedClock
			}
		}
		type rowE struct {
			*embeddedClock
			Z int64
		}
		type rowN struct {
			*namedClock
			Z int64
		}
		type rowD struct {
			*deepClock
			Z int64
		}
		for _, got := range roundTripBoth(t, []rowE{{Z: 1}, {embeddedClock: &embeddedClock{T: when}, Z: 2}, {}}) {
			if got[0].embeddedClock != nil || got[2].embeddedClock != nil {
				t.Fatalf("nil embedded clock read back %#v", got)
			}
			if got[1].embeddedClock == nil || !got[1].T.Equal(when) || got[1].Z != 2 {
				t.Fatalf("present nested time %#v", got[1])
			}
		}
		for _, got := range roundTripBoth(t, []rowN{{Z: 1}, {namedClock: &namedClock{Box: struct{ T time.Time }{T: when}}}}) {
			if got[0].namedClock != nil {
				t.Fatalf("nil named clock read back %#v", got[0])
			}
			if got[1].namedClock == nil || !got[1].Box.T.Equal(when) {
				t.Fatalf("present named clock %#v", got[1])
			}
		}
		for _, got := range roundTripBoth(t, []rowD{{Z: 3}, {deepClock: &deepClock{Mid: struct{ embeddedClock }{embeddedClock: embeddedClock{T: when}}}}}) {
			if got[0].deepClock != nil {
				t.Fatalf("nil deep clock read back %#v", got[0])
			}
			if got[1].deepClock == nil || !got[1].Mid.T.Equal(when) {
				t.Fatalf("present deep clock %#v", got[1])
			}
		}
		// A nested zero time beside another present field keeps the pointer.
		type withSibling struct {
			embeddedClock
			N int64
		}
		type rowS struct {
			*withSibling
			Z int64
		}
		got := readTypedRows[rowS](t, writeGeneric(t, []rowS{{withSibling: &withSibling{N: 5}, Z: 1}}))
		if got[0].withSibling == nil || got[0].N != 5 || got[0].T.UnixNano() != (time.Time{}).UnixNano() {
			t.Fatalf("nested zero beside a value: %#v", got[0])
		}
	})

	t.Run("generic encodings", func(t *testing.T) {
		data := writeGeneric(t, nilRows[:1])
		if got, want := columnInt64s(t, data, 0), []int64{time.Time{}.UnixNano()}; !reflect.DeepEqual(got, want) {
			t.Fatalf("nanos %d, want %d", got, want)
		}
		if got, want := columnInt64s(t, data, 1), []int64{time.Time{}.UnixMilli()}; !reflect.DeepEqual(got, want) {
			t.Fatalf("millis %d, want %d", got, want)
		}
		if got, want := columnInt32s(t, data, 2), []int32{int32(daysSinceUnixEpoch(time.Time{}))}; !reflect.DeepEqual(got, want) {
			t.Fatalf("date %d, want %d", got, want)
		}
		if got, want := columnInt64s(t, data, 4), []int64{1}; !reflect.DeepEqual(got, want) {
			t.Fatalf("z %d", got)
		}
	})
}

func assertNilMatchesZero[T any](t *testing.T, nilRows, zeroRows []T) {
	t.Helper()
	genericNil := writeGeneric(t, nilRows)
	genericZero := writeGeneric(t, zeroRows)
	if !bytes.Equal(genericNil, genericZero) {
		t.Fatal("GenericWriter bytes differ for nil pointer and zero struct")
	}
	writerNil := writeReflected(t, nilRows)
	writerZero := writeReflected(t, zeroRows)
	if !bytes.Equal(writerNil, writerZero) {
		t.Fatal("Writer bytes differ for nil pointer and zero struct")
	}
	if !reflect.DeepEqual(readTypedRows[T](t, genericNil), readTypedRows[T](t, genericZero)) {
		t.Fatal("read-back of nil pointer and zero struct differ")
	}
	bufNil := NewGenericBuffer[T]()
	bufZero := NewGenericBuffer[T]()
	if _, err := bufNil.Write(nilRows); err != nil {
		t.Fatal(err)
	}
	if _, err := bufZero.Write(zeroRows); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rowGroupPayload(t, bufNil), rowGroupPayload(t, bufZero)) {
		t.Fatal("GenericBuffer values differ for nil pointer and zero struct")
	}
	schema := SchemaOf(*new(T))
	for i := range nilRows {
		a := schema.Deconstruct(nil, &nilRows[i])
		b := schema.Deconstruct(nil, &zeroRows[i])
		if !deconstructedEqual(a, b) {
			t.Fatalf("row %d deconstruct\nnil  %v\nzero %v", i, a, b)
		}
		reused := schema.Deconstruct(make(Row, 0, len(b)), &nilRows[i])
		if !deconstructedEqual(reused, b) {
			t.Fatal("reused deconstruct buffer differs")
		}
	}
}

func deconstructedEqual(a, b Row) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Column() != b[i].Column() || a[i].DefinitionLevel() != b[i].DefinitionLevel() || a[i].RepetitionLevel() != b[i].RepetitionLevel() || a[i].IsNull() != b[i].IsNull() {
			return false
		}
		if !a[i].IsNull() && (a[i].Kind() != b[i].Kind() || !bytes.Equal(a[i].Bytes(), b[i].Bytes())) {
			return false
		}
	}
	return true
}

type nilFLBAInner struct {
	A [4]byte
	B [12]byte
	C [16]byte
	U uuid.UUID
	D [9]byte `parquet:"d,decimal(2:20)"`
}

type nilFLBAOuter struct {
	*nilFLBAInner
	Z int64 `parquet:"z"`
}

func TestNilEmbeddedFixedLenByteArray(t *testing.T) {
	if got := decimalFixedLenByteArraySize(20); got != 9 {
		t.Fatalf("decimal(2:20) width %d", got)
	}
	schema := SchemaOf(nilFLBAOuter{})
	for _, name := range []string{"A", "B", "C", "U", "d"} {
		leaf, ok := schema.Lookup(name)
		if !ok {
			t.Fatalf("missing %s in %v", name, columnPaths(schema))
		}
		want := map[string]int{"A": 4, "B": 12, "C": 16, "U": 16, "d": 9}[name]
		if leaf.Node.Type().Length() != want {
			t.Fatalf("%s length %d, want %d", name, leaf.Node.Type().Length(), want)
		}
	}

	id := uuid.MustParse("12345678-1234-1234-1234-123456789abc")
	set := nilFLBAInner{
		A: [4]byte{1, 2, 3, 4},
		B: [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12},
		C: [16]byte{9: 1},
		U: id,
		D: [9]byte{8: 0x2a},
	}
	nilRows := []nilFLBAOuter{{Z: 1}, {}, {Z: 3}}
	zeroRows := []nilFLBAOuter{
		{nilFLBAInner: &nilFLBAInner{}, Z: 1},
		{nilFLBAInner: &nilFLBAInner{}},
		{nilFLBAInner: &nilFLBAInner{}, Z: 3},
	}

	t.Run("zero rows", func(t *testing.T) {
		if n := len(readTypedRows[nilFLBAOuter](t, writeGeneric[nilFLBAOuter](t, nil))); n != 0 {
			t.Fatalf("generic %d", n)
		}
		if n := len(readTypedRows[nilFLBAOuter](t, writeReflected[nilFLBAOuter](t, nil))); n != 0 {
			t.Fatalf("writer %d", n)
		}
		buf := NewGenericBuffer[nilFLBAOuter]()
		if _, err := buf.Write(nil); err != nil || buf.NumRows() != 0 {
			t.Fatalf("buffer rows %d err %v", buf.NumRows(), err)
		}
	})

	for _, n := range []int{1, len(nilRows)} {
		t.Run(string(rune('0'+n))+" rows", func(t *testing.T) {
			assertNilMatchesZero(t, nilRows[:n], zeroRows[:n])
			// The plain writer used to reject a nil pointer for widths other
			// than 16. The value is width zero bytes, same as the zero struct.
			for i := range nilRows[:n] {
				row := schema.Deconstruct(nil, &nilRows[i])
				for _, name := range []string{"A", "B", "C", "U", "d"} {
					leaf, _ := schema.Lookup(name)
					v := row[leaf.ColumnIndex]
					if v.IsNull() || len(v.ByteArray()) != leaf.Node.Type().Length() || !bytes.Equal(v.ByteArray(), make([]byte, leaf.Node.Type().Length())) {
						t.Fatalf("%s row %d: null=%v bytes=%d", name, i, v.IsNull(), len(v.ByteArray()))
					}
				}
			}
		})
	}

	t.Run("present value", func(t *testing.T) {
		got := readTypedRows[nilFLBAOuter](t, writeGeneric(t, []nilFLBAOuter{{nilFLBAInner: &set, Z: 8}}))
		if got[0].nilFLBAInner == nil || got[0].A != set.A || got[0].B != set.B || got[0].C != set.C || got[0].U != set.U || got[0].D != set.D || got[0].Z != 8 {
			t.Fatalf("%#v", got[0])
		}
		reflected := readTypedRows[nilFLBAOuter](t, writeReflected(t, []nilFLBAOuter{{nilFLBAInner: &set, Z: 8}}))
		if !reflect.DeepEqual(reflected, got) {
			t.Fatalf("writer %#v\ngeneric %#v", reflected[0], got[0])
		}
	})
}

type aliasInner struct{ C int32 }
type aliasOuter struct {
	*aliasInner
	Z int64
}

type aliasMid struct{ *aliasInner }
type aliasNested struct {
	*aliasMid
	Z int64
}

func TestEmbeddedPointerReadNoAlias(t *testing.T) {
	rows := []aliasOuter{
		{aliasInner: &aliasInner{C: 1}, Z: 10},
		{aliasInner: &aliasInner{C: 2}, Z: 20},
		{Z: 30},
		{aliasInner: &aliasInner{C: 4}, Z: 40},
		{aliasInner: &aliasInner{C: 5}, Z: 50},
	}
	data := writeGeneric(t, rows)

	t.Run("generic reader", func(t *testing.T) {
		assertReadNoAlias(t, rows, func() (func([]aliasOuter) (int, error), func()) {
			r := NewGenericReader[aliasOuter](bytes.NewReader(data))
			return r.Read, func() { r.Close() }
		})
	})

	t.Run("reader", func(t *testing.T) {
		assertReaderReadNoAlias(t, data, rows)
	})

	t.Run("nested", func(t *testing.T) {
		nested := []aliasNested{
			{aliasMid: &aliasMid{aliasInner: &aliasInner{C: 1}}},
			{aliasMid: &aliasMid{aliasInner: &aliasInner{C: 2}}},
		}
		buf := writeGeneric(t, nested)
		r := NewGenericReader[aliasNested](bytes.NewReader(buf))
		defer r.Close()
		slot := make([]aliasNested, 1)
		if n, err := r.Read(slot); n != 1 {
			t.Fatalf("first read n=%d err=%v", n, err)
		}
		kept := slot[0]
		if n, err := r.Read(slot); n != 1 {
			t.Fatalf("second read n=%d err=%v", n, err)
		}
		if kept.C != 1 || slot[0].C != 2 || kept.aliasInner == slot[0].aliasInner {
			t.Fatalf("kept %#v slot %#v", kept, slot[0])
		}
	})

	t.Run("zero row file leaves destination", func(t *testing.T) {
		empty := writeGeneric[aliasOuter](t, nil)
		old := &aliasInner{C: 9}
		dst := []aliasOuter{{aliasInner: old, Z: 4}}
		r := NewGenericReader[aliasOuter](bytes.NewReader(empty))
		defer r.Close()
		n, err := r.Read(dst)
		if n != 0 || err != io.EOF {
			t.Fatalf("n=%d err=%v", n, err)
		}
		if dst[0].aliasInner != old || old.C != 9 || dst[0].Z != 4 {
			t.Fatalf("destination changed: %#v", dst[0])
		}
		n, err = r.Read(nil)
		if n != 0 || err != io.EOF {
			t.Fatalf("nil dst n=%d err=%v", n, err)
		}
		n, err = r.Read([]aliasOuter{})
		if n != 0 || err != io.EOF {
			t.Fatalf("empty dst n=%d err=%v", n, err)
		}
	})
}

func assertReadNoAlias(t *testing.T, rows []aliasOuter, open func() (func([]aliasOuter) (int, error), func())) {
	t.Helper()
	for _, width := range []int{1, 2, len(rows), len(rows) + 3} {
		read, closeReader := open()
		var got []aliasOuter
		var err error
		for {
			dst := make([]aliasOuter, width)
			// A pointer already in the slot must not be overwritten in place.
			seed := &aliasInner{C: 99}
			dst[0].aliasInner = seed
			var n int
			n, err = read(dst)
			if n > 0 && seed.C != 99 {
				t.Fatalf("width %d mutated a pointer the caller owned", width)
			}
			got = append(got, dst[:n]...)
			if n < width || err != nil {
				break
			}
		}
		closeReader()
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if len(got) != len(rows) {
			t.Fatalf("width %d read %d rows", width, len(got))
		}
		for i := range rows {
			if got[i].Z != rows[i].Z {
				t.Fatalf("width %d row %d Z %d", width, i, got[i].Z)
			}
			switch {
			case rows[i].aliasInner == nil:
				if got[i].aliasInner != nil {
					t.Fatalf("width %d row %d pointer %#v, want nil", width, i, got[i].aliasInner)
				}
			default:
				if got[i].aliasInner == nil || got[i].C != rows[i].C {
					t.Fatalf("width %d row %d %#v", width, i, got[i])
				}
			}
		}
		for i := 0; i < len(got); i++ {
			for j := i + 1; j < len(got); j++ {
				if got[i].aliasInner != nil && got[i].aliasInner == got[j].aliasInner {
					t.Fatalf("width %d rows %d and %d share a pointer", width, i, j)
				}
			}
		}
	}
}

func assertReaderReadNoAlias(t *testing.T, data []byte, rows []aliasOuter) {
	t.Helper()
	r := NewReader(bytes.NewReader(data))
	defer r.Close()
	var got []aliasOuter
	for {
		var row aliasOuter
		seed := &aliasInner{C: 99}
		row.aliasInner = seed
		err := r.Read(&row)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if seed.C != 99 {
			t.Fatal("Reader.Read mutated a pointer the caller owned")
		}
		got = append(got, row)
	}
	if len(got) != len(rows) {
		t.Fatalf("read %d", len(got))
	}
	for i := range rows {
		if rows[i].aliasInner == nil {
			if got[i].aliasInner != nil {
				t.Fatalf("row %d pointer %#v", i, got[i].aliasInner)
			}
			continue
		}
		if got[i].C != rows[i].C || got[i].Z != rows[i].Z {
			t.Fatalf("row %d %#v", i, got[i])
		}
	}
}

func columnInt64s(t *testing.T, data []byte, index int) []int64 {
	t.Helper()
	vals := columnValues(t, data, index)
	out := make([]int64, len(vals))
	for i, v := range vals {
		out[i] = v.Int64()
	}
	return out
}

func columnInt32s(t *testing.T, data []byte, index int) []int32 {
	t.Helper()
	vals := columnValues(t, data, index)
	out := make([]int32, len(vals))
	for i, v := range vals {
		out[i] = v.Int32()
	}
	return out
}

func columnValues(t *testing.T, data []byte, index int) []Value {
	t.Helper()
	f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	chunks := f.RowGroups()[0].ColumnChunks()
	return readColumnValues(t, chunks[index])
}

func rowGroupPayload(t *testing.T, rg RowGroup) [][]string {
	t.Helper()
	chunks := rg.ColumnChunks()
	out := make([][]string, len(chunks))
	for i, chunk := range chunks {
		for _, v := range readColumnValues(t, chunk) {
			out[i] = append(out[i], string(v.Bytes()))
		}
	}
	return out
}

func readColumnValues(t *testing.T, chunk ColumnChunk) []Value {
	t.Helper()
	pages := chunk.Pages()
	defer pages.Close()
	var out []Value
	for {
		page, err := pages.ReadPage()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		vals := make([]Value, page.NumValues())
		n, err := page.Values().ReadValues(vals)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		// Copy bytes out of the page before the next read reuses them.
		for _, v := range vals[:n] {
			if v.Kind() == ByteArray || v.Kind() == FixedLenByteArray {
				v = v.cloneBytes()
			}
			out = append(out, v)
		}
	}
}

func (v Value) cloneBytes() Value {
	b := append([]byte(nil), v.ByteArray()...)
	return FixedLenByteArrayValue(b).Level(int(v.repetitionLevel), int(v.definitionLevel), v.column())
}
