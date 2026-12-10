package parquet_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
)

type bufferedRows struct {
	rows []parquet.Row
}

func (r *bufferedRows) ReadRows(rows []parquet.Row) (int, error) {
	for i := range rows {
		if len(r.rows) == 0 {
			return i, io.EOF
		}
		rows[i] = append(rows[i][:0], r.rows[0]...)
		r.rows = r.rows[1:]
	}
	return len(rows), nil
}

func (w *bufferedRows) WriteRows(rows []parquet.Row) (int, error) {
	for _, row := range rows {
		w.rows = append(w.rows, row.Clone())
	}
	return len(rows), nil
}

func TestMultiRowWriter(t *testing.T) {
	b1 := new(bufferedRows)
	b2 := new(bufferedRows)
	mw := parquet.MultiRowWriter(b1, b2)

	rows := []parquet.Row{
		{
			parquet.Int32Value(10).Level(0, 0, 0),
			parquet.Int32Value(11).Level(0, 0, 1),
			parquet.Int32Value(12).Level(0, 0, 2),
		},
		{
			parquet.Int32Value(20).Level(0, 0, 0),
			parquet.Int32Value(21).Level(0, 0, 1),
			parquet.Int32Value(22).Level(0, 0, 2),
		},
	}

	n, err := mw.WriteRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(rows) {
		t.Fatalf("number of rows written mismatch: got=%d want=%d", n, len(rows))
	}

	assertEqualRows(t, rows, b1.rows)
	assertEqualRows(t, rows, b2.rows)
}

func TestRowClone(t *testing.T) {
	row := parquet.Row{
		parquet.ValueOf(42).Level(0, 1, 0),
		parquet.ValueOf("Hello World").Level(1, 1, 1),
	}
	if clone := row.Clone(); !row.Equal(clone) {
		t.Error("row and its clone are not equal")
	}
}

func TestDeconstructionReconstruction(t *testing.T) {
	type Person struct {
		FirstName string
		LastName  string
		Age       int     `parquet:",optional"`
		Weight    float64 `parquet:",optional"`
	}

	type Details struct {
		Person *Person
	}

	type Friend struct {
		ID      [16]byte `parquet:",uuid"`
		Details *Details
	}

	type User struct {
		ID      [16]byte `parquet:",uuid"`
		Details *Details
		Friends []Friend `parquet:",list,optional"`
	}

	type List2 struct {
		Value string `parquet:",optional"`
	}

	type List1 struct {
		List2 []List2 `parquet:",list"`
	}

	type List0 struct {
		List1 []List1 `parquet:",list"`
	}

	type nestedListsLevel1 struct {
		Level2 []string `parquet:"level2"`
	}

	type nestedLists struct {
		Level1 []nestedListsLevel1 `parquet:"level1"`
	}

	tests := []struct {
		scenario string
		input    any
		values   [][]parquet.Value
	}{
		{
			scenario: "single field",
			input: struct {
				Name string
			}{Name: "Luke"},
			values: [][]parquet.Value{
				0: {parquet.ValueOf("Luke").Level(0, 0, 0)},
			},
		},

		{
			scenario: "multiple fields",
			input: Person{
				FirstName: "Han",
				LastName:  "Solo",
				Age:       42,
				Weight:    81.5,
			},
			values: [][]parquet.Value{
				0: {parquet.ValueOf("Han").Level(0, 0, 0)},
				1: {parquet.ValueOf("Solo").Level(0, 0, 1)},
				2: {parquet.ValueOf(42).Level(0, 1, 2)},
				3: {parquet.ValueOf(81.5).Level(0, 1, 3)},
			},
		},

		{
			scenario: "empty repeated field",
			input: struct {
				Symbols []string
			}{
				Symbols: []string{},
			},
			values: [][]parquet.Value{
				0: {parquet.ValueOf(nil).Level(0, 0, 0)},
			},
		},

		{
			scenario: "single repeated field",
			input: struct {
				Symbols []string
			}{
				Symbols: []string{"EUR", "USD", "GBP", "JPY"},
			},
			values: [][]parquet.Value{
				0: {
					parquet.ValueOf("EUR").Level(0, 1, 0),
					parquet.ValueOf("USD").Level(1, 1, 0),
					parquet.ValueOf("GBP").Level(1, 1, 0),
					parquet.ValueOf("JPY").Level(1, 1, 0),
				},
			},
		},

		{
			scenario: "multiple repeated field",
			input: struct {
				Symbols []string
				Values  []float32
			}{
				Symbols: []string{"EUR", "USD", "GBP", "JPY"},
				Values:  []float32{0.1, 0.2, 0.3, 0.4},
			},
			values: [][]parquet.Value{
				0: {
					parquet.ValueOf("EUR").Level(0, 1, 0),
					parquet.ValueOf("USD").Level(1, 1, 0),
					parquet.ValueOf("GBP").Level(1, 1, 0),
					parquet.ValueOf("JPY").Level(1, 1, 0),
				},
				1: {
					parquet.ValueOf(float32(0.1)).Level(0, 1, 0),
					parquet.ValueOf(float32(0.2)).Level(1, 1, 0),
					parquet.ValueOf(float32(0.3)).Level(1, 1, 0),
					parquet.ValueOf(float32(0.4)).Level(1, 1, 0),
				},
			},
		},

		{
			scenario: "top level nil pointer field",
			input: struct {
				Person *Person
			}{
				Person: nil,
			},
			// Here there are four nil values because the Person type has four
			// fields but it is nil.
			values: [][]parquet.Value{
				0: {parquet.ValueOf(nil).Level(0, 0, 0)},
				1: {parquet.ValueOf(nil).Level(0, 0, 0)},
				2: {parquet.ValueOf(nil).Level(0, 0, 0)},
				3: {parquet.ValueOf(nil).Level(0, 0, 0)},
			},
		},

		{
			scenario: "top level slice pointer",
			input: struct {
				List []*List2
			}{
				List: []*List2{
					{Value: "foo"},
					{Value: "bar"},
				},
			},
			values: [][]parquet.Value{
				0: {
					parquet.ValueOf("foo").Level(0, 2, 0),
					parquet.ValueOf("bar").Level(1, 2, 0),
				},
			},
		},

		{
			scenario: "sub level nil pointer field",
			input: User{
				ID: uuid.MustParse("A65B576D-9299-4769-9D93-04BE0583F027"),
				Details: &Details{
					Person: nil,
				},
			},
			// Here there are four nil values because the Person type has four
			// fields but it is nil.
			values: [][]parquet.Value{
				// User.ID
				0: {parquet.ValueOf(uuid.MustParse("A65B576D-9299-4769-9D93-04BE0583F027"))},
				// User.Details.Person
				1: {parquet.ValueOf(nil).Level(0, 1, 0)},
				2: {parquet.ValueOf(nil).Level(0, 1, 0)},
				3: {parquet.ValueOf(nil).Level(0, 1, 0)},
				4: {parquet.ValueOf(nil).Level(0, 1, 0)},
				// User.Friends.ID
				5: {parquet.ValueOf(nil).Level(0, 0, 0)},
				// User.Friends.Details.Person
				6: {parquet.ValueOf(nil).Level(0, 0, 0)},
				7: {parquet.ValueOf(nil).Level(0, 0, 0)},
				8: {parquet.ValueOf(nil).Level(0, 0, 0)},
				9: {parquet.ValueOf(nil).Level(0, 0, 0)},
			},
		},

		{
			scenario: "deeply nested structure",
			input: struct {
				User User
			}{
				User: User{
					ID: uuid.MustParse("A65B576D-9299-4769-9D93-04BE0583F027"),
					Details: &Details{
						Person: &Person{
							FirstName: "Luke",
							LastName:  "Skywalker",
						},
					},
					Friends: []Friend{
						{
							ID: uuid.MustParse("1B76F8D0-82C6-403F-A104-DCDA69207220"),
							Details: &Details{
								Person: &Person{
									FirstName: "Han",
									LastName:  "Solo",
								},
							},
						},

						{
							ID: uuid.MustParse("C43C8852-CCE5-40E6-B0DF-7212A5633346"),
							Details: &Details{
								Person: &Person{
									FirstName: "Leia",
									LastName:  "Skywalker",
								},
							},
						},

						{
							ID: uuid.MustParse("E78642A8-0931-4D5F-918F-24DC8FF445B0"),
							Details: &Details{
								Person: &Person{
									FirstName: "C3PO",
									LastName:  "Droid",
								},
							},
						},
					},
				},
			},

			values: [][]parquet.Value{
				// User.ID
				0: {parquet.ValueOf(uuid.MustParse("A65B576D-9299-4769-9D93-04BE0583F027"))},

				// User.Details
				1: {parquet.ValueOf("Luke").Level(0, 2, 0)},
				2: {parquet.ValueOf("Skywalker").Level(0, 2, 0)},
				3: {parquet.ValueOf(nil).Level(0, 2, 0)},
				4: {parquet.ValueOf(nil).Level(0, 2, 0)},

				5: { // User.Friends.ID
					parquet.ValueOf(uuid.MustParse("1B76F8D0-82C6-403F-A104-DCDA69207220")).Level(0, 2, 0),
					parquet.ValueOf(uuid.MustParse("C43C8852-CCE5-40E6-B0DF-7212A5633346")).Level(1, 2, 0),
					parquet.ValueOf(uuid.MustParse("E78642A8-0931-4D5F-918F-24DC8FF445B0")).Level(1, 2, 0),
				},

				6: { // User.Friends.Details.Person.FirstName
					parquet.ValueOf("Han").Level(0, 4, 0),
					parquet.ValueOf("Leia").Level(1, 4, 0),
					parquet.ValueOf("C3PO").Level(1, 4, 0),
				},

				7: { // User.Friends.Details.Person.LastName
					parquet.ValueOf("Solo").Level(0, 4, 0),
					parquet.ValueOf("Skywalker").Level(1, 4, 0),
					parquet.ValueOf("Droid").Level(1, 4, 0),
				},

				8: { // User.Friends.Details.Person.Age
					parquet.ValueOf(nil).Level(0, 4, 0),
					parquet.ValueOf(nil).Level(1, 4, 0),
					parquet.ValueOf(nil).Level(1, 4, 0),
				},

				9: { // User.Friends.Details.Person.Weight
					parquet.ValueOf(nil).Level(0, 4, 0),
					parquet.ValueOf(nil).Level(1, 4, 0),
					parquet.ValueOf(nil).Level(1, 4, 0),
				},
			},
		},

		{
			scenario: "multiple repeated levels",
			input: List0{
				List1: []List1{
					{List2: []List2{{Value: "A"}, {Value: "B"}}},
					{List2: []List2{}}, // parquet doesn't differentiate between empty repeated and a nil list
					{List2: []List2{{Value: "C"}}},
					{List2: []List2{}},
					{List2: []List2{{Value: "D"}, {Value: "E"}, {Value: "F"}}},
					{List2: []List2{{Value: "G"}, {Value: "H"}, {Value: "I"}}},
				},
			},
			values: [][]parquet.Value{
				{
					parquet.ValueOf("A").Level(0, 3, 0),
					parquet.ValueOf("B").Level(2, 3, 0),
					parquet.ValueOf(nil).Level(1, 1, 0),
					parquet.ValueOf("C").Level(1, 3, 0),
					parquet.ValueOf(nil).Level(1, 1, 0),
					parquet.ValueOf("D").Level(1, 3, 0),
					parquet.ValueOf("E").Level(2, 3, 0),
					parquet.ValueOf("F").Level(2, 3, 0),
					parquet.ValueOf("G").Level(1, 3, 0),
					parquet.ValueOf("H").Level(2, 3, 0),
					parquet.ValueOf("I").Level(2, 3, 0),
				},
			},
		},

		// https://blog.twitter.com/engineering/en_us/a/2013/dremel-made-simple-with-parquet

		// message nestedLists {
		//   repeated group level1 {
		//     repeated string level2;
		//   }
		// }
		// ---
		// {
		//   level1: {
		//     level2: a
		//     level2: b
		//     level2: c
		//   },
		//   level1: {
		//     level2: d
		//     level2: e
		//     level2: f
		//     level2: g
		//   }
		// }
		//
		{
			scenario: "twitter blog example 1",
			input: nestedLists{
				Level1: []nestedListsLevel1{
					{Level2: []string{"a", "b", "c"}},
					{Level2: []string{"d", "e", "f", "g"}},
				},
			},
			values: [][]parquet.Value{
				0: {
					parquet.ValueOf("a").Level(0, 2, 0),
					parquet.ValueOf("b").Level(2, 2, 0),
					parquet.ValueOf("c").Level(2, 2, 0),
					parquet.ValueOf("d").Level(1, 2, 0),
					parquet.ValueOf("e").Level(2, 2, 0),
					parquet.ValueOf("f").Level(2, 2, 0),
					parquet.ValueOf("g").Level(2, 2, 0),
				},
			},
		},

		// message nestedLists {
		//   repeated group level1 {
		//     repeated string level2;
		//   }
		// }
		// ---
		// {
		//   level1: {
		//     level2: h
		//   },
		//   level1: {
		//     level2: i
		//     level2: j
		//   }
		// }
		//
		{
			scenario: "twitter blog example 2",
			input: nestedLists{
				Level1: []nestedListsLevel1{
					{Level2: []string{"h"}},
					{Level2: []string{"i", "j"}},
				},
			},
			values: [][]parquet.Value{
				0: {
					parquet.ValueOf("h").Level(0, 2, 0),
					parquet.ValueOf("i").Level(1, 2, 0),
					parquet.ValueOf("j").Level(2, 2, 0),
				},
			},
		},

		// message AddressBook {
		//   required string owner;
		//   repeated string ownerPhoneNumbers;
		//   repeated group contacts {
		//     required string name;
		//     optional string phoneNumber;
		//   }
		// }
		// ---
		// AddressBook {
		//   owner: "Julien Le Dem",
		//   ownerPhoneNumbers: "555 123 4567",
		//   ownerPhoneNumbers: "555 666 1337",
		//   contacts: {
		//     name: "Dmitriy Ryaboy",
		//     phoneNumber: "555 987 6543",
		//   },
		//   contacts: {
		//     name: "Chris Aniszczyk"
		//   }
		// }
		{
			scenario: "twitter blog example 3",
			input: AddressBook{
				Owner: "Julien Le Dem",
				OwnerPhoneNumbers: []string{
					"555 123 4567",
					"555 666 1337",
				},
				Contacts: []Contact{
					{
						Name:        "Dmitriy Ryaboy",
						PhoneNumber: "555 987 6543",
					},
					{
						Name: "Chris Aniszczyk",
					},
				},
			},
			values: [][]parquet.Value{
				0: { // AddressBook.owner
					parquet.ValueOf("Julien Le Dem").Level(0, 0, 0),
				},
				1: { // AddressBook.ownerPhoneNumbers
					parquet.ValueOf("555 123 4567").Level(0, 1, 0),
					parquet.ValueOf("555 666 1337").Level(1, 1, 0),
				},
				2: { // AddressBook.contacts.name
					parquet.ValueOf("Dmitriy Ryaboy").Level(0, 1, 0),
					parquet.ValueOf("Chris Aniszczyk").Level(1, 1, 0),
				},
				3: { // AddressBook.contacts.phoneNumber
					parquet.ValueOf("555 987 6543").Level(0, 2, 0),
					parquet.ValueOf(nil).Level(1, 1, 0),
				},
			},
		},
		{
			scenario: "uuids",
			input: struct {
				A [16]byte `parquet:",uuid"`
				B string   `parquet:",uuid"`
			}{A: uuid.MustParse("a65b576d-9299-4769-9d93-04be0583f027"), B: "a65b576d-9299-4769-9d93-04be0583f027"},
			values: [][]parquet.Value{
				0: {
					parquet.ValueOf(uuid.MustParse("a65b576d-9299-4769-9d93-04be0583f027")).Level(0, 0, 0),
				},
				1: {
					parquet.ValueOf(uuid.MustParse("a65b576d-9299-4769-9d93-04be0583f027")).Level(0, 0, 1),
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.scenario, func(t *testing.T) {
			schema := parquet.SchemaOf(test.input)
			row := schema.Deconstruct(nil, test.input)
			values := columnsOf(row)

			t.Logf("\n%s", schema)

			for columnIndex, expect := range test.values {
				assertEqualValues(t, columnIndex, expect, values[columnIndex])
			}

			newValue := reflect.New(reflect.TypeOf(test.input))
			if err := schema.Reconstruct(newValue.Interface(), row); err != nil {
				t.Errorf("reconstruction of the parquet row into a go value failed:\n\t%v", err)
			} else if !reflect.DeepEqual(newValue.Elem().Interface(), test.input) {
				t.Errorf("reconstruction of the parquet row into a go value produced the wrong output:\nwant = %#v\ngot  = %#v", test.input, newValue.Elem())
			}

			for columnIndex := range test.values {
				values[columnIndex] = nil
			}

			for columnIndex, unexpected := range values {
				if unexpected != nil {
					t.Errorf("unexpected column index %d found with %d values in it", columnIndex, len(unexpected))
				}
			}
		})
	}
}

func TestDeconstructDate(t *testing.T) {
	type row struct {
		Required time.Time  `parquet:"required,date"`
		Optional time.Time  `parquet:"optional,date,optional"`
		Pointer  *time.Time `parquet:"pointer,date"`
	}
	schema := parquet.SchemaOf(row{})
	for _, test := range []struct {
		date time.Time
		day  int32
	}{
		{time.Date(2025, 3, 15, 0, 0, 0, 0, time.UTC), 20162},
		{time.Date(2025, 3, 15, 23, 59, 59, 999999999, time.UTC), 20162},
		{time.Date(2025, 3, 16, 0, 0, 0, 0, time.UTC), 20163},
		{time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC), -3653},
		{time.Date(2500, 6, 15, 0, 0, 0, 0, time.UTC), 193744},
		{time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), 0},
		{time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), -719162},
		{time.Unix((int64(math.MaxInt32)-1)*86400, 0).UTC(), math.MaxInt32 - 1},
		{time.Unix(int64(math.MaxInt32)*86400, 0).UTC(), math.MaxInt32},
		{time.Unix((int64(math.MaxInt32)+1)*86400-1, 999999999).UTC(), math.MaxInt32},
		// Out-of-range writes keep the saturated-duration fallback.
		{time.Unix((int64(math.MaxInt32)+1)*86400, 0).UTC(), 106751},
	} {
		t.Run(test.date.Format(time.RFC3339Nano), func(t *testing.T) {
			when := test.date
			input := row{Required: when, Optional: when, Pointer: &when}
			want := parquet.Row{
				parquet.Int32Value(test.day).Level(0, 0, 0),
				parquet.Int32Value(test.day).Level(0, 1, 1),
				parquet.Int32Value(test.day).Level(0, 1, 2),
			}
			if when.IsZero() {
				want[1] = parquet.NullValue().Level(0, 0, 1)
			}
			got := schema.Deconstruct(nil, input)
			if !got.Equal(want) {
				t.Fatalf("date values: got %+v, want %+v", got, want)
			}

			input.Optional = time.Time{}
			input.Pointer = nil
			want[1] = parquet.NullValue().Level(0, 0, 1)
			want[2] = parquet.NullValue().Level(0, 0, 2)
			got = schema.Deconstruct(got[:0], input)
			if !got.Equal(want) {
				t.Fatalf("date values with nulls: got %+v, want %+v", got, want)
			}
		})
	}
}

func TestReconstructUint64(t *testing.T) {
	type record struct{ Value uint64 }
	type untyped struct{ Value any }
	schema := parquet.SchemaOf(record{})
	for _, v := range []uint64{0, 1<<63 - 1, 1 << 63, 1<<64 - 1} {
		row := schema.Deconstruct(nil, record{v})
		for _, test := range []struct {
			dst  any
			want any
		}{
			{new(any), map[string]any{"Value": v}},
			{&map[string]any{}, map[string]any{"Value": v}},
			{new(untyped), untyped{v}},
		} {
			if err := schema.Reconstruct(test.dst, row); err != nil {
				t.Fatal(err)
			}
			if got := reflect.ValueOf(test.dst).Elem().Interface(); !reflect.DeepEqual(got, test.want) {
				t.Errorf("reconstruct %d into %T: got %#v, want %#v", v, test.dst, got, test.want)
			}
		}
	}
}

func TestReconstructMapInInterface(t *testing.T) {
	type S struct {
		M any
	}
	type T struct {
		M map[string]string
	}
	schema := parquet.SchemaOf(T{})

	// Test with non-empty map
	row := schema.Deconstruct(nil, T{M: map[string]string{"hello": "world"}})
	var result S
	err := schema.Reconstruct(&result, row)
	if err != nil {
		t.Fatal(err)
	}
	reconstructedMap, ok := result.M.(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any, got %T", result.M)
	}
	if len(reconstructedMap) != 1 || reconstructedMap["hello"] != "world" {
		t.Errorf("unexpected map content: %#v", reconstructedMap)
	}

	// Test with empty map
	row = schema.Deconstruct(nil, T{M: map[string]string{}})
	result = S{}
	err = schema.Reconstruct(&result, row)
	if err != nil {
		t.Fatal(err)
	}
	reconstructedMap, ok = result.M.(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any, got %T", result.M)
	}
	if len(reconstructedMap) != 0 {
		t.Errorf("expected empty map, got %#v", reconstructedMap)
	}

	type mapValue struct {
		Names []string `parquet:",list"`
	}
	type flatValue struct {
		Name string `parquet:"name"`
	}
	flat := flatValue{Name: "first"}
	nested := mapValue{Names: []string{"first", "second"}}
	for _, test := range []struct {
		name  string
		input any
		want  any
	}{
		{"flat Go value", struct{ M map[string]*flatValue }{map[string]*flatValue{"key": &flat}}, &flat},
		{"nested Go value", struct{ M map[string]mapValue }{map[string]mapValue{"key": nested}}, nested},
	} {
		t.Run(test.name, func(t *testing.T) {
			schema := parquet.SchemaOf(test.input)
			row := schema.Deconstruct(nil, test.input)
			var result S
			if err := schema.Reconstruct(&result, row); err != nil {
				t.Fatal(err)
			}
			if want := map[string]any{"key": test.want}; !reflect.DeepEqual(result.M, want) {
				t.Errorf("got %#v, want %#v", result.M, want)
			}
			var buf bytes.Buffer
			if err := parquet.Write[any](&buf, []any{test.input}, schema); err != nil {
				t.Fatal(err)
			}
			read, err := parquet.Read[any](bytes.NewReader(buf.Bytes()), int64(buf.Len()), schema)
			if err != nil {
				t.Fatal(err)
			}
			if want := []any{map[string]any{"M": map[string]any{"key": test.want}}}; !reflect.DeepEqual(read, want) {
				t.Errorf("read %#v, want %#v", read, want)
			}
		})
	}

	t.Run("file map field", func(t *testing.T) {
		input := T{M: map[string]string{"hello": "world"}}
		var buf bytes.Buffer
		if err := parquet.Write(&buf, []T{input}); err != nil {
			t.Fatal(err)
		}
		data := bytes.NewReader(buf.Bytes())
		file, err := parquet.OpenFile(data, data.Size())
		if err != nil {
			t.Fatal(err)
		}
		var result struct{ M map[string]any }
		if err := file.Schema().Reconstruct(&result, schema.Deconstruct(nil, input)); err != nil {
			t.Fatal(err)
		}
		if want := map[string]any{"hello": "world"}; !reflect.DeepEqual(result.M, want) {
			t.Errorf("got %#v, want %#v", result.M, want)
		}
	})
}

func TestReconstructMapReuse(t *testing.T) {
	type record struct {
		M map[string]int64
	}
	rows := []record{
		{M: map[string]int64{"a": 1, "b": 2}},
		{M: map[string]int64{"c": 3}},
		{M: map[string]int64{}},
	}
	schema := parquet.SchemaOf(record{})
	data := new(bytes.Buffer)
	if err := parquet.Write(data, rows); err != nil {
		t.Fatal(err)
	}

	t.Run("typed", func(t *testing.T) {
		testReconstructMapReuse(t, schema, data.Bytes(), rows)
	})
	t.Run("interface", func(t *testing.T) {
		type dynamic struct{ M any }
		want := make([]dynamic, len(rows))
		for i, row := range rows {
			m := make(map[string]any, len(row.M))
			for k, v := range row.M {
				m[k] = v
			}
			want[i].M = m
		}
		testReconstructMapReuse(t, schema, data.Bytes(), want)
	})
	t.Run("file schema concrete value", func(t *testing.T) {
		source := []struct{ M map[string]uint32 }{
			{M: map[string]uint32{"a": ^uint32(0), "b": 2}},
			{M: map[string]uint32{"c": 3}},
			{M: map[string]uint32{}},
		}
		var data bytes.Buffer
		if err := parquet.Write(&data, source); err != nil {
			t.Fatal(err)
		}
		want := []record{
			{M: map[string]int64{"a": -1, "b": 2}},
			{M: map[string]int64{"c": 3}},
			{M: map[string]int64{}},
		}
		testReconstructMapReuse(t, nil, data.Bytes(), want)
	})
	t.Run("file schema nonempty interface", func(t *testing.T) {
		value, zero := deprecated.Int96{1, 2, 3}, deprecated.Int96{}
		source := []struct{ M map[string]*deprecated.Int96 }{
			{M: map[string]*deprecated.Int96{"a": &value, "b": nil}},
			{M: map[string]*deprecated.Int96{"c": &zero}},
			{M: map[string]*deprecated.Int96{}},
		}
		var data bytes.Buffer
		if err := parquet.Write(&data, source); err != nil {
			t.Fatal(err)
		}
		type destination struct{ M map[string]fmt.Stringer }
		want := []destination{
			{M: map[string]fmt.Stringer{"a": &value, "b": (*deprecated.Int96)(nil)}},
			{M: map[string]fmt.Stringer{"c": &zero}},
			{M: map[string]fmt.Stringer{}},
		}
		testReconstructMapReuse(t, nil, data.Bytes(), want)
	})
}

func testReconstructMapReuse[T any](t *testing.T, schema *parquet.Schema, data []byte, want []T) {
	t.Helper()
	if schema == nil {
		file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		schema = file.Schema()
	}
	for _, entry := range []string{"Reconstruct", "Read"} {
		t.Run(entry, func(t *testing.T) {
			// A non-nil interface holding a map must also accept the next row.
			defer func() {
				if err := recover(); err != nil {
					t.Errorf("map reconstruction panicked: %v", err)
				}
			}()
			reader := parquet.NewGenericReader[T](bytes.NewReader(data), schema)
			defer reader.Close()
			batch := make([]T, 1)
			raw := make([]parquet.Row, 1)
			var retained []T
			for i := range want {
				if entry == "Read" {
					n, err := reader.Read(batch)
					if n != 1 || (err != nil && !errors.Is(err, io.EOF)) {
						t.Fatalf("read row %d: n=%d err=%v", i, n, err)
					}
				} else {
					n, err := reader.ReadRows(raw)
					if n != 1 || (err != nil && !errors.Is(err, io.EOF)) {
						t.Fatalf("read raw row %d: n=%d err=%v", i, n, err)
					}
					if err := schema.Reconstruct(&batch[0], raw[0]); err != nil {
						t.Fatalf("reconstruct row %d: %v", i, err)
					}
				}
				retained = append(retained, batch[0])
				if !reflect.DeepEqual(retained, want[:i+1]) {
					t.Errorf("reconstructed and retained rows: got %#v, want %#v", retained, want[:i+1])
				}
			}
		})
	}
}

func columnsOf(row parquet.Row) [][]parquet.Value {
	columns := make([][]parquet.Value, 0)
	row.Range(func(_ int, c []parquet.Value) bool {
		columns = append(columns, c)
		return true
	})
	return columns
}

func assertEqualRows(t *testing.T, want, got []parquet.Row) {
	if len(want) != len(got) {
		t.Errorf("number of rows mismatch: want=%d got=%d", len(want), len(got))
		return
	}

	for i := range want {
		row1, row2 := want[i], got[i]

		if len(row1) != len(row2) {
			t.Errorf("number of values in row %d mismatch: want=%d got=%d", i, len(row1), len(row2))
			continue
		}

		for j := range row1 {
			if value1, value2 := row1[j], row2[j]; !parquet.DeepEqual(value1, value2) {
				t.Errorf("values of row %d at index %d mismatch: want=%+v got=%+v", i, j, value1, value2)
			}
		}
	}
}

func assertEqualValues(t *testing.T, columnIndex int, want, got []parquet.Value) {
	n := len(want)

	if len(want) != len(got) {
		t.Errorf("wrong number of values in column %d: want=%d got=%d", columnIndex, len(want), len(got))
		if len(want) > len(got) {
			n = len(got)
		}
	}

	for i := range n {
		v1, v2 := want[i], got[i]

		if !parquet.Equal(v1, v2) {
			t.Errorf("values at index %d mismatch in column %d: want=%#v got=%#v", i, columnIndex, v1, v2)
		}
		if columnIndex != int(v2.Column()) {
			t.Errorf("column index mismatch in column %d: want=%d got=%#v", i, columnIndex, v2)
		}
		if v1.RepetitionLevel() != v2.RepetitionLevel() {
			t.Errorf("repetition levels at index %d mismatch in column %d: want=%#v got=%#v", i, columnIndex, v1, v2)
		}
		if v1.DefinitionLevel() != v2.DefinitionLevel() {
			t.Errorf("definition levels at index %d mismatch in column %d: want=%#v got=%#v", i, columnIndex, v1, v2)
		}
	}
}

func BenchmarkDeconstruct(b *testing.B) {
	row := &AddressBook{
		Owner: "Julien Le Dem",
		OwnerPhoneNumbers: []string{
			"555 123 4567",
			"555 666 1337",
		},
		Contacts: []Contact{
			{
				Name:        "Dmitriy Ryaboy",
				PhoneNumber: "555 987 6543",
			},
			{
				Name: "Chris Aniszczyk",
			},
		},
	}

	schema := parquet.SchemaOf(row)
	buffer := parquet.Row{}

	for b.Loop() {
		buffer = schema.Deconstruct(buffer[:0], row)
	}
}

func BenchmarkReconstruct(b *testing.B) {
	row := &AddressBook{
		Owner: "Julien Le Dem",
		OwnerPhoneNumbers: []string{
			"555 123 4567",
			"555 666 1337",
		},
		Contacts: []Contact{
			{
				Name:        "Dmitriy Ryaboy",
				PhoneNumber: "555 987 6543",
			},
			{
				Name: "Chris Aniszczyk",
			},
		},
	}

	schema := parquet.SchemaOf(row)
	values := schema.Deconstruct(nil, row)
	buffer := AddressBook{}

	for b.Loop() {
		buffer = AddressBook{}

		if err := schema.Reconstruct(&buffer, values); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkReconstructWideMap exercises a map with two repeated descendants per entry.
func BenchmarkReconstructWideMap(b *testing.B) {
	type mapValue struct {
		Names  []string `parquet:",list"`
		Scores []int64  `parquet:",list"`
	}
	type record struct {
		Items map[string]mapValue
	}
	input := record{Items: make(map[string]mapValue)}
	for i := range 32 {
		input.Items[fmt.Sprintf("key-%02d", i)] = mapValue{
			Names:  []string{"first", "second", "third"},
			Scores: []int64{1, 2, 3},
		}
	}
	schema := parquet.SchemaOf(input)
	row := schema.Deconstruct(nil, input)
	b.ReportAllocs()
	for b.Loop() {
		var output record
		if err := schema.Reconstruct(&output, row); err != nil {
			b.Fatal(err)
		}
	}
}
