package parquet

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

func TestConvertRowGroupCompactColumns(t *testing.T) {
	fields := make(Group)
	var input Row
	for i := range 64 {
		fields[fmt.Sprintf("c%02d", i)] = Int(64)
		input = append(input, Int64Value(int64(i)).Level(0, 0, i))
	}
	source := NewBuffer(NewSchema("source", fields))
	if _, err := source.WriteRows([]Row{input, input}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		target Node
		values []int64
	}{
		{"projected", Group{"c01": Int(64), "c63": Int(64)}, []int64{1, 63}},
		{"reordered", SchemaOf(new(struct {
			Last  int64 `parquet:"c63"`
			First int64 `parquet:"c01"`
		})), []int64{63, 1}},
		{"missing", Group{"missing": Int(64)}, []int64{0}},
		{"empty", Group{}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			conv, err := Convert(NewSchema(test.name, test.target), source.Schema())
			if err != nil {
				t.Fatal(err)
			}
			for i, col := range []int{1, 63} {
				if test.name == "projected" && conv.Column(i) != col {
					t.Fatalf("Column(%d) = %d, want %d", i, conv.Column(i), col)
				}
			}
			group := ConvertRowGroup(source, conv)
			rows := group.Rows()
			defer rows.Close()
			out := make([]Row, 3)
			n, err := rows.ReadRows(out)
			if n != 2 || err != io.EOF {
				t.Fatalf("ReadRows = %d, %v", n, err)
			}
			for _, row := range out[:n] {
				if len(row) != len(test.values) || cap(row) > 2 {
					t.Fatalf("row len=%d cap=%d, want %d projected values", len(row), cap(row), len(test.values))
				}
				for i, want := range test.values {
					if row[i].Int64() != want || row[i].Column() != i {
						t.Errorf("column %d = %v", i, row[i])
					}
				}
			}
			if err := rows.SeekToRow(1); err != nil {
				t.Fatal(err)
			}
			if n, err := rows.ReadRows(out); n != 1 || err != io.EOF {
				t.Fatalf("ReadRows after seek = %d, %v", n, err)
			}
			// The caller's conversion still accepts the original layout.
			original := []Row{input.Clone()}
			if _, err := conv.Convert(original); err != nil {
				t.Fatal(err)
			}
			if !original[0].Equal(out[0]) {
				t.Fatalf("original conversion = %v, projected = %v", original[0], out[0])
			}
			if test.name == "projected" {
				narrowFields := make(Group)
				for i := range 32 {
					name := fmt.Sprintf("c%02d", i)
					narrowFields[name] = fields[name]
				}
				narrow := NewBuffer(NewSchema("narrow", narrowFields))
				if _, err := narrow.WriteRows([]Row{input[:32]}); err != nil {
					t.Fatal(err)
				}
				reader := ConvertRowGroup(narrow, conv).Rows()
				defer reader.Close()
				if n, err := reader.ReadRows(out); n != 1 || (err != nil && err != io.EOF) || out[0][0].Int64() != 1 || out[0][1].Int64() != 0 {
					t.Fatalf("narrow source = %v, %d, %v", out[:n], n, err)
				}
			}
		})
	}
}

func TestConvertRowGroupCustomConversion(t *testing.T) {
	type Source struct{ A, B, C, D, E, F, G, H, I int64 }
	type Target struct{ C int64 }
	source := NewGenericBuffer[Source]()
	if _, err := source.Write([]Source{{A: 1, B: 2, C: 3}}); err != nil {
		t.Fatal(err)
	}
	conv, err := Convert(SchemaOf(new(Target)), source.Schema())
	if err != nil {
		t.Fatal(err)
	}
	custom := &sourceLayoutConversion{Conversion: conv, width: 9}
	rows := ConvertRowGroup(source, custom).Rows()
	defer rows.Close()
	out := make([]Row, 1)
	if n, err := rows.ReadRows(out); n != 1 || (err != nil && err != io.EOF) {
		t.Fatalf("ReadRows = %d, %v", n, err)
	}
	if !custom.called || len(out[0]) != 1 || out[0][0].Int64() != 3 {
		t.Fatalf("custom conversion returned %v", out)
	}
}

type sourceLayoutConversion struct {
	Conversion
	width  int
	called bool
}

func (c *sourceLayoutConversion) Convert(rows []Row) (int, error) {
	c.called = true
	for _, row := range rows {
		if len(row) != c.width {
			return 0, fmt.Errorf("source width = %d, want %d", len(row), c.width)
		}
		for i, v := range row {
			if v.Column() != i {
				return 0, fmt.Errorf("source index = %d, want %d", v.Column(), i)
			}
		}
	}
	return c.Conversion.Convert(rows)
}

func TestConvertRowGroupCompactVariant(t *testing.T) {
	shredded, err := ShreddedVariant(String())
	if err != nil {
		t.Fatal(err)
	}
	type ignored struct{ A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P int64 }
	type Source struct {
		A       int64   `parquet:"a"`
		Ignored ignored `parquet:"ignored"`
		Var     any     `parquet:"var,variant"`
	}
	type Target struct {
		Var any `parquet:"var,variant"`
	}
	schema := NewSchema("source", Group{"a": Int(64), "ignored": SchemaOf(new(ignored)), "var": shredded})
	var data bytes.Buffer
	if err := Write(&data, []Source{{A: 7, Var: "hello"}, {A: 8, Var: int64(42)}}, schema); err != nil {
		t.Fatal(err)
	}
	got, err := Read[Target](bytes.NewReader(data.Bytes()), int64(data.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Var != "hello" || got[1].Var != int64(42) {
		t.Fatalf("read projected variant = %v", got)
	}

	// Another retained column moves the variant's compacted source offset.
	type MixedTarget struct {
		A   int64 `parquet:"a"`
		Var any   `parquet:"var,variant"`
	}
	mixed, err := Read[MixedTarget](bytes.NewReader(data.Bytes()), int64(data.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(mixed) != 2 || mixed[0].A != 7 || mixed[0].Var != "hello" || mixed[1].A != 8 || mixed[1].Var != int64(42) {
		t.Fatalf("read mixed projection = %v", mixed)
	}
}

func TestConvertRowGroupCompactRepeated(t *testing.T) {
	type Source struct {
		Ignored struct{ A, B, C, D int64 }
		Kept    []int64
	}
	type Target struct{ Kept []int64 }
	source := NewGenericBuffer[Source]()
	if _, err := source.Write([]Source{{Kept: []int64{1, 2}}, {}, {Kept: []int64{3}}}); err != nil {
		t.Fatal(err)
	}
	conv, err := Convert(SchemaOf(new(Target)), source.Schema())
	if err != nil {
		t.Fatal(err)
	}
	// Reuse the selected column's grown buffer from a full-layout call.
	warm := []Row{source.Schema().Deconstruct(nil, &Source{Kept: []int64{7, 8}})}
	if _, err := conv.Convert(warm); err != nil {
		t.Fatal(err)
	}
	reader := NewGenericRowGroupReader[Target](ConvertRowGroup(source, conv))
	defer reader.Close()
	out := make([]Target, 4)
	n, err := reader.Read(out)
	if n != 3 || (err != nil && err != io.EOF) {
		t.Fatalf("Read = %d, %v", n, err)
	}
	if len(out[0].Kept) != 2 || out[0].Kept[0] != 1 || out[0].Kept[1] != 2 || len(out[1].Kept) != 0 || len(out[2].Kept) != 1 || out[2].Kept[0] != 3 {
		t.Fatalf("read projected lists = %v", out[:n])
	}
}

func TestConvertRowGroupCompactMissingLevels(t *testing.T) {
	type Source struct {
		Ignored struct{ A, B, C, D int64 }
		Item    *struct{ Known int64 }
	}
	type Target struct{ Item *struct{ Missing int64 } }
	source := NewGenericBuffer[Source]()
	if _, err := source.Write([]Source{{Item: &struct{ Known int64 }{Known: 1}}, {}, {Item: &struct{ Known int64 }{Known: 2}}}); err != nil {
		t.Fatal(err)
	}
	reader := NewGenericRowGroupReader[Target](source)
	defer reader.Close()
	out := make([]Target, 4)
	n, err := reader.Read(out)
	if n != 3 || (err != nil && err != io.EOF) {
		t.Fatalf("Read = %d, %v", n, err)
	}
	if out[0].Item == nil || out[0].Item.Missing != 0 || out[1].Item != nil || out[2].Item == nil || out[2].Item.Missing != 0 {
		t.Fatalf("read missing optional fields = %v", out[:n])
	}
}

func TestConvertRowGroupSharedConversion(t *testing.T) {
	type padding struct{ A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P int64 }
	type sourceRow struct {
		Ignored padding
		A       string
		B       int64
	}
	type targetRow struct{ A, B int64 }
	source := NewGenericBuffer[sourceRow]()
	if _, err := source.Write([]sourceRow{{A: "1", B: 2}, {A: "3", B: 4}}); err != nil {
		t.Fatal(err)
	}
	conv, err := Convert(SchemaOf(new(targetRow)), source.Schema())
	if err != nil {
		t.Fatal(err)
	}
	rows := ConvertRowGroup(source, conv).Rows()
	defer rows.Close()
	out := make([]Row, 2)
	if n, err := rows.ReadRows(out); n != 2 || (err != nil && err != io.EOF) {
		t.Fatalf("ReadRows = %d, %v", n, err)
	}
	makeRow := func(a string, b int64) Row {
		return source.Schema().Deconstruct(nil, &sourceRow{A: a, B: b})
	}
	input := []Row{makeRow("7", 8), makeRow("bad", 99)}
	if n, err := conv.Convert(input); n != 1 || err == nil {
		t.Fatalf("Convert before error = %d, %v", n, err)
	}
	input = []Row{makeRow("9", 10)}
	if n, err := conv.Convert(input); n != 1 || err != nil || input[0][1].Int64() != 10 {
		t.Fatalf("Convert after error = %v, %d, %v", input, n, err)
	}
	row := makeRow("11", 0)
	input = []Row{row[:len(row)-1]}
	if n, err := conv.Convert(input); n != 1 || err != nil || input[0][0].Int64() != 11 || input[0][1].Int64() != 0 {
		t.Fatalf("Convert missing last column = %v, %d, %v", input, n, err)
	}
}

func TestConvertRowGroupInvalidVariant(t *testing.T) {
	for _, name := range []string{"avar", "zvar"} {
		t.Run(name, func(t *testing.T) {
			fields := make(Group)
			var row Row
			for i := range 8 {
				fields[fmt.Sprintf("c%d", i)] = Int(64)
				row = append(row, Int64Value(int64(i)).Level(0, 0, i))
			}
			fields[name] = variantNode{Node: Group{"typed_value": Group{}}}
			source := NewBuffer(NewSchema("source", fields))
			if _, err := source.WriteRows([]Row{row}); err != nil {
				t.Fatal(err)
			}
			conv, err := Convert(NewSchema("target", Group{name: Variant()}), source.Schema())
			if err != nil {
				t.Fatal(err)
			}
			rows := ConvertRowGroup(source, conv).Rows()
			defer rows.Close()
			if n, err := rows.ReadRows(make([]Row, 1)); n != 0 || err == nil {
				t.Fatalf("ReadRows = %d, %v, want invalid variant error", n, err)
			}
		})
	}
}
