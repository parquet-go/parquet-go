package parquet_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/format"
)

type AddressBook1 struct {
	Owner             string   `parquet:"owner,zstd"`
	OwnerPhoneNumbers []string `parquet:"ownerPhoneNumbers,gzip"`
}

type AddressBook2 struct {
	Owner             string    `parquet:"owner,zstd"`
	OwnerPhoneNumbers []string  `parquet:"ownerPhoneNumbers,gzip"`
	Contacts          []Contact `parquet:"contacts"`
	Extra             string    `parquet:"extra"`
}

type AddressBook3 struct {
	Owner    string     `parquet:"owner,zstd"`
	Contacts []Contact2 `parquet:"contacts"`
}

type Contact2 struct {
	Name         string   `parquet:"name"`
	PhoneNumbers []string `parquet:"phoneNumbers,zstd"`
	Addresses    []string `parquet:"addresses,zstd"`
}

type AddressBook4 struct {
	Owner    string     `parquet:"owner,zstd"`
	Contacts []Contact2 `parquet:"contacts"`
	Extra    string     `parquet:"extra"`
}

type SimpleNumber struct {
	Number *int64 `parquet:"number,optional"`
}

type SimpleContact struct {
	Numbers []SimpleNumber `parquet:"numbers"`
}

type SimpleAddressBook struct {
	Name    string
	Contact SimpleContact
}

type SimpleAddressBook2 struct {
	Name    string
	Contact SimpleContact
	Extra   string
}

type ListOfIDs struct {
	IDs []uint64
}

var conversionTests = [...]struct {
	scenario string
	from     any
	to       any
}{
	{
		scenario: "convert between rows which have the same schema",
		from: AddressBook{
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
		to: AddressBook{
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
	},

	{
		scenario: "missing column",
		from:     struct{ FirstName, LastName string }{FirstName: "Luke", LastName: "Skywalker"},
		to:       struct{ LastName string }{LastName: "Skywalker"},
	},

	{
		scenario: "missing optional column",
		from: struct {
			FirstName *string
			LastName  string
		}{FirstName: new("Luke"), LastName: "Skywalker"},
		to: struct{ LastName string }{LastName: "Skywalker"},
	},

	{
		scenario: "missing repeated column",
		from: struct {
			ID    uint64
			Names []string
		}{ID: 42, Names: []string{"me", "myself", "I"}},
		to: struct{ ID uint64 }{ID: 42},
	},

	{
		scenario: "extra column",
		from:     struct{ LastName string }{LastName: "Skywalker"},
		to:       struct{ FirstName, LastName string }{LastName: "Skywalker"},
	},

	{
		scenario: "extra optional column",
		from:     struct{ ID uint64 }{ID: 2},
		to: struct {
			ID      uint64
			Details *struct{ FirstName, LastName string }
		}{ID: 2, Details: nil},
	},

	{
		scenario: "extra repeated column",
		from:     struct{ ID uint64 }{ID: 1},
		to: struct {
			ID    uint64
			Names []string
		}{ID: 1, Names: []string{}},
	},

	{
		scenario: "extra required column from repeated",
		from: struct{ ListOfIDs ListOfIDs }{
			ListOfIDs: ListOfIDs{IDs: []uint64{0, 1, 2}},
		},
		to: struct {
			MainID    uint64
			ListOfIDs ListOfIDs
		}{
			ListOfIDs: ListOfIDs{IDs: []uint64{0, 1, 2}},
		},
	},

	{
		scenario: "extra fields in repeated group",
		from: struct{ Books []AddressBook1 }{
			Books: []AddressBook1{
				{
					Owner:             "me",
					OwnerPhoneNumbers: []string{"123-456-7890", "321-654-0987"},
				},
				{
					Owner:             "you",
					OwnerPhoneNumbers: []string{"000-000-0000"},
				},
			},
		},
		to: struct{ Books []AddressBook2 }{
			Books: []AddressBook2{
				{
					Owner:             "me",
					OwnerPhoneNumbers: []string{"123-456-7890", "321-654-0987"},
					Contacts:          []Contact{},
				},
				{
					Owner:             "you",
					OwnerPhoneNumbers: []string{"000-000-0000"},
					Contacts:          []Contact{},
				},
			},
		},
	},

	{
		scenario: "extra column on complex struct",
		from: AddressBook{
			Owner:             "Julien Le Dem",
			OwnerPhoneNumbers: []string{},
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
		to: AddressBook2{
			Owner:             "Julien Le Dem",
			OwnerPhoneNumbers: []string{},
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
	},

	{
		scenario: "required to optional leaf",
		from:     struct{ Name string }{Name: "Luke"},
		to:       struct{ Name *string }{Name: new("Luke")},
	},

	{
		scenario: "required to repeated leaf",
		from:     struct{ Name string }{Name: "Luke"},
		to:       struct{ Name []string }{Name: []string{"Luke"}},
	},

	{
		scenario: "optional to required leaf",
		from:     struct{ Name *string }{Name: new("Luke")},
		to:       struct{ Name string }{Name: "Luke"},
	},

	{
		scenario: "optional to repeated leaf",
		from:     struct{ Name *string }{Name: new("Luke")},
		to:       struct{ Name []string }{Name: []string{"Luke"}},
	},

	{
		scenario: "optional to repeated leaf (null)",
		from:     struct{ Name *string }{Name: nil},
		to:       struct{ Name []string }{Name: []string{}},
	},

	{
		scenario: "repeated to required leaf",
		from:     struct{ Name []string }{Name: []string{"Luke", "Han", "Leia"}},
		to:       struct{ Name string }{Name: "Luke"},
	},

	{
		scenario: "repeated to optional leaf",
		from:     struct{ Name []string }{Name: []string{"Luke", "Han", "Leia"}},
		to:       struct{ Name *string }{Name: new("Luke")},
	},

	{
		scenario: "required to optional group",
		from: struct{ Book AddressBook }{
			Book: AddressBook{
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
		},
		to: struct{ Book *AddressBook }{
			Book: &AddressBook{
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
		},
	},

	{
		scenario: "required to optional group (empty)",
		from: struct{ Book AddressBook }{
			Book: AddressBook{},
		},
		to: struct{ Book *AddressBook }{
			Book: &AddressBook{
				OwnerPhoneNumbers: []string{},
				Contacts:          []Contact{},
			},
		},
	},

	{
		scenario: "optional to required group (null)",
		from: struct{ Book *AddressBook }{
			Book: nil,
		},
		to: struct{ Book AddressBook }{
			Book: AddressBook{
				OwnerPhoneNumbers: []string{},
				Contacts:          []Contact{},
			},
		},
	},

	{
		scenario: "optional to repeated group (null)",
		from:     struct{ Book *AddressBook }{Book: nil},
		to:       struct{ Book []AddressBook }{Book: []AddressBook{}},
	},

	{
		scenario: "optional to repeated optional group (null)",
		from:     struct{ Book *AddressBook }{Book: nil},
		to:       struct{ Book []*AddressBook }{Book: []*AddressBook{}},
	},

	{
		scenario: "convert unsigned integers",
		from: struct {
			Signed, Unsigned, Text32, Float32, Double32 uint32
			Text64, Float64, Double64                   uint64
		}{
			math.MaxUint32, math.MaxUint32, math.MaxUint32, math.MaxUint32, math.MaxUint32,
			math.MaxUint64, math.MaxUint64, math.MaxUint64,
		},
		to: struct {
			Signed   int64
			Unsigned uint64
			Text32   string
			Float32  float32
			Double32 float64
			Text64   string
			Float64  float32
			Double64 float64
		}{
			math.MaxUint32, math.MaxUint32, "4294967295", math.MaxUint32, math.MaxUint32,
			"18446744073709551615", math.MaxUint64, math.MaxUint64,
		},
	},

	{
		scenario: "handle nested repeated elements during conversion",
		from: AddressBook3{
			Owner: "Julien Le Dem",
			Contacts: []Contact2{
				{
					Name: "Dmitriy Ryaboy",
					PhoneNumbers: []string{
						"555 987 6543",
						"555 123 4567",
					},
					Addresses: []string{},
				},
				{
					Name: "Chris Aniszczyk",
					PhoneNumbers: []string{
						"555 345 8129",
					},
					Addresses: []string{
						"42 Wallaby Way Sydney",
						"1 White House Way",
					},
				},
				{
					Name: "Bob Ross",
					PhoneNumbers: []string{
						"555 198 3628",
					},
					Addresses: []string{
						"::1",
					},
				},
			},
		},
		to: AddressBook4{
			Owner: "Julien Le Dem",
			Contacts: []Contact2{
				{
					Name: "Dmitriy Ryaboy",
					PhoneNumbers: []string{
						"555 987 6543",
						"555 123 4567",
					},
					Addresses: []string{},
				},
				{
					Name: "Chris Aniszczyk",
					PhoneNumbers: []string{
						"555 345 8129",
					},
					Addresses: []string{
						"42 Wallaby Way Sydney",
						"1 White House Way",
					},
				},
				{
					Name: "Bob Ross",
					PhoneNumbers: []string{
						"555 198 3628",
					},
					Addresses: []string{
						"::1",
					},
				},
			},
			Extra: "",
		},
	},

	{
		scenario: "handle nested repeated elements during conversion",
		from: SimpleAddressBook{
			Name: "New Contact",
			Contact: SimpleContact{
				Numbers: []SimpleNumber{
					{
						Number: nil,
					},
					{
						Number: newInt64(1329),
					},
				},
			},
		},
		to: SimpleAddressBook2{
			Name: "New Contact",
			Contact: SimpleContact{
				Numbers: []SimpleNumber{
					{
						Number: nil,
					},
					{
						Number: newInt64(1329),
					},
				},
			},
			Extra: "",
		},
	},
}

func TestConvert(t *testing.T) {
	for _, test := range conversionTests {
		t.Run(test.scenario, func(t *testing.T) {
			to := parquet.SchemaOf(test.to)
			from := parquet.SchemaOf(test.from)

			conv, err := parquet.Convert(to, from)
			if err != nil {
				t.Fatal(err)
			}

			row := from.Deconstruct(nil, test.from)
			rowbuf := []parquet.Row{row}
			n, err := conv.Convert(rowbuf)
			if err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Errorf("wrong number of rows got converted: want=1 got=%d", n)
			}
			row = rowbuf[0]

			value := reflect.New(reflect.TypeOf(test.to))
			if err := to.Reconstruct(value.Interface(), row); err != nil {
				t.Fatal(err)
			}

			value = value.Elem()
			if !reflect.DeepEqual(value.Interface(), test.to) {
				t.Errorf("converted value mismatch:\nwant = %#v\ngot  = %#v", test.to, value.Interface())
			}
		})
	}
}

func TestConvertRowReaderSeek(t *testing.T) {
	type record struct{ Values []int64 }
	schema := parquet.SchemaOf(new(record))
	conv, err := parquet.Convert(schema, schema)
	if err != nil {
		t.Fatal(err)
	}

	var input []parquet.Row
	maxValues := 0
	for _, values := range [][]int64{nil, {1}, {2, 3}, {4, 5, 6}, {7}, {8, 9, 10, 11}, {12}} {
		row := schema.Deconstruct(nil, record{Values: values})
		input = append(input, row)
		maxValues = max(maxValues, len(row))
	}

	for _, batchSize := range []int{1, 3, 4} {
		for seek := 0; seek <= len(input)+1; seek++ {
			t.Run(fmt.Sprintf("batch=%d/seek=%d", batchSize, seek), func(t *testing.T) {
				reader := parquet.ConvertRowReader(&bufferedRows{rows: input}, conv).(parquet.RowReadSeeker)
				if err := reader.SeekToRow(int64(seek)); err != nil {
					t.Fatal(err)
				}

				defer func() {
					if p := recover(); p != nil {
						t.Fatalf("ReadRows panicked: %v", p)
					}
				}()

				rows := make([]parquet.Row, batchSize)
				for i := range rows {
					rows[i] = make(parquet.Row, 0, maxValues)
				}
				var got []parquet.Row
				for {
					n, err := reader.ReadRows(rows)
					for _, row := range rows[:n] {
						got = append(got, row.Clone())
					}
					if err != nil {
						if !errors.Is(err, io.EOF) {
							t.Fatal(err)
						}
						break
					}
					if n == 0 {
						t.Fatal("ReadRows made no progress")
					}
				}

				want := input[min(seek, len(input)):]
				if len(got) != len(want) {
					t.Fatalf("number of rows mismatch: got=%d want=%d", len(got), len(want))
				}
				for i := range want {
					if !got[i].Equal(want[i]) {
						t.Errorf("row %d mismatch: got=%v want=%v", i, got[i], want[i])
					}
				}
				if err := reader.SeekToRow(-1); err == nil {
					t.Error("backward seek succeeded")
				}
			})
		}
	}
}

func TestConvertRowReaderSeekAfterRead(t *testing.T) {
	type record struct{ V int64 }
	schema := parquet.SchemaOf(new(record))
	conv, err := parquet.Convert(schema, schema)
	if err != nil {
		t.Fatal(err)
	}
	input := make([]parquet.Row, 8)
	for i := range input {
		input[i] = schema.Deconstruct(nil, record{V: int64(i)})
	}

	t.Run("reproducer", func(t *testing.T) {
		reader := openConverted(conv, input)
		rows := make([]parquet.Row, 2)
		n, err := reader.ReadRows(rows)
		if err != nil || n != 2 {
			t.Fatalf("ReadRows = %d, %v", n, err)
		}
		if rows[0][0].Int64() != 0 || rows[1][0].Int64() != 1 {
			t.Fatalf("ReadRows = %d, %d", rows[0][0].Int64(), rows[1][0].Int64())
		}
		if err := reader.SeekToRow(5); err != nil {
			t.Fatal(err)
		}
		n, err = reader.ReadRows(rows[:1])
		if err != nil || n != 1 {
			t.Fatalf("ReadRows after SeekToRow(5) = %d, %v", n, err)
		}
		if got := rows[0][0].Int64(); got != 5 {
			t.Fatalf("after SeekToRow(5) got %d, want 5", got)
		}
	})

	t.Run("backward", func(t *testing.T) {
		reader := openConverted(conv, input)
		rows := make([]parquet.Row, 3)
		n, err := reader.ReadRows(rows)
		if err != nil || n != 3 {
			t.Fatalf("ReadRows = %d, %v", n, err)
		}
		if err := reader.SeekToRow(1); err == nil {
			t.Fatal("SeekToRow(1) succeeded after reading 3 rows")
		}
		n, err = reader.ReadRows(rows[:1])
		if err != nil || n != 1 {
			t.Fatalf("ReadRows after rejected seek = %d, %v", n, err)
		}
		if got := rows[0][0].Int64(); got != 3 {
			t.Fatalf("after rejected SeekToRow(1) got %d, want 3", got)
		}
	})

	t.Run("int64", func(t *testing.T) {
		testConvertRowReaderSeekMatrix(t, conv, input)
	})

	t.Run("repeated", func(t *testing.T) {
		type repeated struct{ Values []int64 }
		schema := parquet.SchemaOf(new(repeated))
		conv, err := parquet.Convert(schema, schema)
		if err != nil {
			t.Fatal(err)
		}
		var input []parquet.Row
		for _, values := range [][]int64{nil, {1}, {2, 3}, {4, 5, 6}, {7}, {8, 9, 10, 11}, {12}} {
			input = append(input, schema.Deconstruct(nil, repeated{Values: values}))
		}
		testConvertRowReaderSeekMatrix(t, conv, input)
	})
}

// testConvertRowReaderSeekMatrix checks the position tracked for a converted
// reader whose source is not a RowSeeker. Counts cover an empty source, a
// single row, and the full input. Batches cover one row, a factor of the
// int64 input, and a size that splits it.
func testConvertRowReaderSeekMatrix(t *testing.T, conv parquet.Conversion, all []parquet.Row) {
	t.Helper()
	for _, n := range []int{0, 1, len(all)} {
		input := all[:n]
		for _, batch := range []int{1, 3, 4} {
			t.Run(fmt.Sprintf("rows=%d/batch=%d", n, batch), func(t *testing.T) {
				t.Run("empty-dest", func(t *testing.T) {
					testConvertSeekEmptyDest(t, conv, input, batch)
				})
				t.Run("sequential", func(t *testing.T) {
					testConvertSeekSequential(t, conv, input, batch)
				})
				prefixes := []int{0}
				if n > 0 {
					prefixes = append(prefixes, 1)
				}
				if n > 2 {
					prefixes = append(prefixes, 2)
				}
				for _, prefix := range prefixes {
					for _, target := range convertSeekTargets(n, prefix, batch) {
						t.Run(fmt.Sprintf("prefix=%d/%s", prefix, target.name), func(t *testing.T) {
							testConvertSeekInterleaved(t, conv, input, batch, prefix, target.row)
						})
					}
					if prefix+1 < n-1 {
						t.Run(fmt.Sprintf("prefix=%d/retarget-earlier", prefix), func(t *testing.T) {
							testConvertSeekRetarget(t, conv, input, batch, prefix, n-1, prefix+1)
						})
						t.Run(fmt.Sprintf("prefix=%d/retarget-later", prefix), func(t *testing.T) {
							testConvertSeekRetarget(t, conv, input, batch, prefix, prefix+1, n-1)
						})
					}
				}
			})
		}
	}
}

type convertSeekTarget struct {
	name string
	row  int
}

func convertSeekTargets(n, prefix, batch int) []convertSeekTarget {
	targets := []convertSeekTarget{{name: "current", row: prefix}, {name: "past-eof", row: n + 1}}
	seen := map[int]bool{prefix: true, n + 1: true}
	add := func(name string, row int) {
		if row < prefix || seen[row] {
			return
		}
		seen[row] = true
		targets = append(targets, convertSeekTarget{name: name, row: row})
	}
	if n != prefix {
		add("eof", n)
	}
	if batch > 1 && prefix+1 < n && prefix+1 < prefix+batch {
		add("inside-batch", prefix+1)
	}
	if far := prefix + batch; far <= n {
		add("across-batches", far)
	}
	if farther := prefix + 2*batch; farther <= n {
		add("across-batches-further", farther)
	}
	return targets
}

func testConvertSeekEmptyDest(t *testing.T, conv parquet.Conversion, input []parquet.Row, batch int) {
	t.Helper()
	reader := openConverted(conv, input)
	for _, buf := range [][]parquet.Row{nil, {}} {
		n, err := reader.ReadRows(buf)
		if n != 0 || err != nil {
			t.Fatalf("ReadRows(empty) = %d, %v; want 0, nil", n, err)
		}
	}
	assertConvertSeekPosition(t, reader, 0)
	assertConvertSeekSuffix(t, reader, input, batch, 0)
}

func testConvertSeekSequential(t *testing.T, conv parquet.Conversion, input []parquet.Row, batch int) {
	t.Helper()
	reader := openConverted(conv, input)
	buf := prepareSeekBuf(batch, seekRowWidth(input))
	pos := 0
	sawShortEOF := false
	for {
		n, err := reader.ReadRows(buf)
		if n < 0 || n > len(buf) {
			t.Fatalf("ReadRows = %d", n)
		}
		for i := range n {
			if !buf[i].Equal(input[pos+i]) {
				t.Fatalf("row %d: got %v want %v", pos+i, buf[i], input[pos+i])
			}
		}
		pos += n
		if errors.Is(err, io.EOF) {
			if n > 0 {
				sawShortEOF = true
			}
			assertConvertSeekPosition(t, reader, pos)
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("ReadRows made no progress")
		}
		assertConvertSeekPosition(t, reader, pos)
	}
	if pos != len(input) {
		t.Fatalf("position = %d, want %d", pos, len(input))
	}
	if len(input)%batch != 0 && !sawShortEOF {
		t.Fatal("expected io.EOF returned with rows")
	}
	if len(input)%batch == 0 && sawShortEOF {
		t.Fatal("expected io.EOF only from an empty read")
	}

	// A read that returns no rows leaves the position unchanged.
	n, err := reader.ReadRows(buf)
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadRows at EOF = %d, %v", n, err)
	}
	assertConvertSeekPosition(t, reader, len(input))

	// Seeking past the end once the source is exhausted consumes nothing.
	if err := reader.SeekToRow(int64(len(input) + 1)); err != nil {
		t.Fatal(err)
	}
	n, err = reader.ReadRows(buf)
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadRows past EOF = %d, %v", n, err)
	}
	assertConvertSeekPosition(t, reader, len(input))
}

func testConvertSeekInterleaved(t *testing.T, conv parquet.Conversion, input []parquet.Row, batch, prefix, target int) {
	t.Helper()
	reader := openConverted(conv, input)
	readConvertedCount(t, reader, input, batch, prefix)
	for _, buf := range [][]parquet.Row{nil, {}} {
		n, err := reader.ReadRows(buf)
		if n != 0 || err != nil {
			t.Fatalf("ReadRows(empty) at %d = %d, %v; want 0, nil", prefix, n, err)
		}
	}
	assertConvertSeekPosition(t, reader, prefix)
	if err := reader.SeekToRow(int64(target)); err != nil {
		t.Fatalf("SeekToRow(%d): %v", target, err)
	}
	// A rejected backward seek must not clear the forward target.
	assertConvertSeekBackwardRejected(t, reader, prefix)
	assertConvertSeekSuffix(t, reader, input, batch, target)
	assertConvertSeekPosition(t, reader, len(input))
}

func testConvertSeekRetarget(t *testing.T, conv parquet.Conversion, input []parquet.Row, batch, prefix, first, second int) {
	t.Helper()
	reader := openConverted(conv, input)
	readConvertedCount(t, reader, input, batch, prefix)
	if err := reader.SeekToRow(int64(first)); err != nil {
		t.Fatalf("SeekToRow(%d): %v", first, err)
	}
	if err := reader.SeekToRow(int64(second)); err != nil {
		t.Fatalf("SeekToRow(%d): %v", second, err)
	}
	assertConvertSeekBackwardRejected(t, reader, prefix)
	assertConvertSeekSuffix(t, reader, input, batch, second)
	assertConvertSeekPosition(t, reader, len(input))
}

func TestConvertRowReaderSeekErrorRows(t *testing.T) {
	type record struct{ V int64 }
	schema := parquet.SchemaOf(new(record))
	conv, err := parquet.Convert(schema, schema)
	if err != nil {
		t.Fatal(err)
	}
	rowsOf := func(n int) []parquet.Row {
		rows := make([]parquet.Row, n)
		for i := range rows {
			rows[i] = schema.Deconstruct(nil, record{V: int64(i)})
		}
		return rows
	}
	boom := errors.New("boom")

	tests := []struct {
		name       string
		n          int
		after      int
		batch      int
		seek       int
		emptyFirst bool
		want       []int64
		pos        int
		rest       int
	}{
		{name: "zero", n: 0, after: 0, batch: 1, seek: -1, want: nil, pos: 0, rest: -1},
		{name: "zero/empty-dest", n: 0, after: 0, batch: 4, seek: -1, emptyFirst: true, want: nil, pos: 0, rest: -1},
		{name: "one", n: 1, after: 1, batch: 1, seek: -1, want: []int64{0}, pos: 1, rest: 1},
		{name: "one/batch", n: 1, after: 1, batch: 4, seek: -1, want: []int64{0}, pos: 1, rest: 1},
		{name: "many", n: 8, after: 3, batch: 4, seek: -1, want: []int64{0, 1, 2}, pos: 3, rest: 3},
		{name: "many/batch-1", n: 8, after: 3, batch: 1, seek: -1, want: []int64{0, 1, 2}, pos: 3, rest: 3},
		{name: "many/empty-dest", n: 8, after: 3, batch: 4, seek: -1, emptyFirst: true, want: []int64{0, 1, 2}, pos: 3, rest: 3},
		{name: "partial", n: 8, after: 3, batch: 4, seek: 1, want: []int64{1, 2}, pos: 3, rest: 3},
		{name: "partial/batch-3", n: 8, after: 3, batch: 3, seek: 1, want: []int64{1, 2}, pos: 3, rest: 3},
		{name: "full-skip", n: 8, after: 3, batch: 4, seek: 3, want: nil, pos: 3, rest: 3},
		{name: "full-skip/batch-1", n: 8, after: 3, batch: 1, seek: 3, want: nil, pos: 3, rest: 3},
		{name: "pending-seek", n: 8, after: 3, batch: 4, seek: 5, want: nil, pos: 3, rest: 5},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := rowsOf(test.n)
			src := &rowsThenErr{rows: input, after: test.after, err: boom}
			reader := parquet.ConvertRowReader(src, conv).(parquet.RowReadSeeker)
			if test.emptyFirst {
				n, err := reader.ReadRows(nil)
				if n != 0 || err != nil {
					t.Fatalf("ReadRows(nil) = %d, %v; want 0, nil", n, err)
				}
				assertConvertSeekPosition(t, reader, 0)
			}
			if test.seek >= 0 {
				if err := reader.SeekToRow(int64(test.seek)); err != nil {
					t.Fatal(err)
				}
			}

			buf := prepareSeekBuf(test.batch, 1)
			var got []int64
			var gotErr error
			for {
				n, err := reader.ReadRows(buf)
				for i := range n {
					got = append(got, buf[i][0].Int64())
				}
				if err != nil {
					gotErr = err
					break
				}
				if n == 0 {
					t.Fatal("ReadRows made no progress")
				}
			}
			if !errors.Is(gotErr, boom) {
				t.Fatalf("error = %v, want %v", gotErr, boom)
			}
			if len(got) != len(test.want) {
				t.Fatalf("rows with error = %v, want %v", got, test.want)
			}
			for i := range test.want {
				if got[i] != test.want[i] {
					t.Fatalf("rows with error = %v, want %v", got, test.want)
				}
			}

			// The rows delivered with the error were consumed. An empty
			// follow-up read does not move the position, and a rejected
			// backward seek does not clear a still-pending forward target.
			n, err := reader.ReadRows(nil)
			if n != 0 || err != nil {
				t.Fatalf("ReadRows(nil) after error = %d, %v", n, err)
			}
			assertConvertSeekBackwardRejected(t, reader, test.pos)

			if test.rest < 0 {
				// No row was consumed. A later read still reports the error
				// and the position stays put.
				n, err := reader.ReadRows(buf[:1])
				if n != 0 || !errors.Is(err, boom) {
					t.Fatalf("second read = %d, %v; want 0, %v", n, err, boom)
				}
				assertConvertSeekPosition(t, reader, test.pos)
				return
			}
			assertConvertSeekSuffix(t, reader, input, test.batch, test.rest)
			assertConvertSeekPosition(t, reader, test.n)
		})
	}
}

// rowsThenErr returns err from ReadRows once after rows have been consumed.
// after <= 0 returns err before consuming a row. An empty destination
// consumes nothing and returns no error.
type rowsThenErr struct {
	rows  []parquet.Row
	after int
	err   error
	read  int
}

func (r *rowsThenErr) ReadRows(dst []parquet.Row) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if r.err != nil && r.after <= 0 {
		return 0, r.err
	}
	n := 0
	for n < len(dst) && len(r.rows) > 0 {
		dst[n] = append(dst[n][:0], r.rows[0]...)
		r.rows = r.rows[1:]
		r.read++
		n++
		if r.err != nil && r.read == r.after {
			return n, r.err
		}
	}
	if len(r.rows) == 0 {
		return n, io.EOF
	}
	return n, nil
}

func openConverted(conv parquet.Conversion, input []parquet.Row) parquet.RowReadSeeker {
	return parquet.ConvertRowReader(&bufferedRows{rows: input}, conv).(parquet.RowReadSeeker)
}

func seekRowWidth(rows []parquet.Row) int {
	w := 1
	for _, row := range rows {
		if len(row) > w {
			w = len(row)
		}
	}
	return w
}

func prepareSeekBuf(batch, width int) []parquet.Row {
	buf := make([]parquet.Row, batch)
	for i := range buf {
		buf[i] = make(parquet.Row, 0, width)
	}
	return buf
}

func readConvertedCount(t *testing.T, reader parquet.RowReader, input []parquet.Row, batch, want int) {
	t.Helper()
	if want == 0 {
		return
	}
	buf := prepareSeekBuf(batch, seekRowWidth(input))
	got := 0
	for got < want {
		k := min(batch, want-got)
		n, err := reader.ReadRows(buf[:k])
		if n < 0 || n > k {
			t.Fatalf("ReadRows = %d", n)
		}
		for i := range n {
			if !buf[i].Equal(input[got+i]) {
				t.Fatalf("row %d: got %v want %v", got+i, buf[i], input[got+i])
			}
		}
		got += n
		if err != nil {
			if errors.Is(err, io.EOF) && got == want {
				return
			}
			t.Fatalf("read %d/%d: %v", got, want, err)
		}
		if n == 0 {
			t.Fatalf("ReadRows stalled at %d/%d", got, want)
		}
	}
}

func readConvertedAll(t *testing.T, reader parquet.RowReader, batch, width int) []parquet.Row {
	t.Helper()
	buf := prepareSeekBuf(batch, width)
	var got []parquet.Row
	for {
		n, err := reader.ReadRows(buf)
		for i := range n {
			got = append(got, buf[i].Clone())
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			return got
		}
		if n == 0 {
			t.Fatal("ReadRows made no progress")
		}
	}
}

func assertConvertSeekSuffix(t *testing.T, reader parquet.RowReader, input []parquet.Row, batch, target int) {
	t.Helper()
	got := readConvertedAll(t, reader, batch, seekRowWidth(input))
	start := min(target, len(input))
	want := input[start:]
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d starting at %d", len(got), len(want), start)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("row %d: got %v want %v", start+i, got[i], want[i])
		}
	}
}

func assertConvertSeekBackwardRejected(t *testing.T, reader parquet.RowSeeker, pos int) {
	t.Helper()
	for row := int64(-1); row < int64(pos); row++ {
		err := reader.SeekToRow(row)
		if err == nil {
			t.Fatalf("SeekToRow(%d) succeeded; position is %d", row, pos)
		}
		want := fmt.Sprintf("from row %d to %d", pos, row)
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("SeekToRow(%d) error %q, want substring %q", row, err, want)
		}
	}
}

func assertConvertSeekPosition(t *testing.T, reader parquet.RowSeeker, pos int) {
	t.Helper()
	assertConvertSeekBackwardRejected(t, reader, pos)
	if err := reader.SeekToRow(int64(pos)); err != nil {
		t.Fatalf("SeekToRow(%d): %v", pos, err)
	}
}

//go:fix inline
func newInt64(i int64) *int64 { return new(i) }

//go:fix inline
func newString(s string) *string { return new(s) }

type convertedTypeOnly struct{ parquet.Type }

func (convertedTypeOnly) LogicalType() *format.LogicalType { return nil }

func TestConvertValue(t *testing.T) {
	now := time.Unix(42, 0)
	ms := now.UnixMilli()
	us := now.UnixMicro()
	ns := now.UnixNano()

	msType := parquet.Timestamp(parquet.Millisecond).Type()
	msVal := parquet.ValueOf(ms)
	if msVal.Int64() != ms {
		t.Errorf("converted value mismatch:\nwant = %+v\ngot  = %+v", ms, msVal.Int64())
	}

	usType := parquet.Timestamp(parquet.Microsecond).Type()
	usVal := parquet.ValueOf(us)
	if usVal.Int64() != us {
		t.Errorf("converted value mismatch:\nwant = %+v\ngot  = %+v", us, usVal.Int64())
	}

	nsType := parquet.Timestamp(parquet.Nanosecond).Type()
	nsVal := parquet.ValueOf(ns)
	if nsVal.Int64() != ns {
		t.Errorf("converted value mismatch:\nwant = %+v\ngot  = %+v", ns, nsVal.Int64())
	}

	var timestampConversionTests = [...]struct {
		scenario  string
		fromType  parquet.Type
		fromValue parquet.Value
		toType    parquet.Type
		toValue   parquet.Value
		wantErr   error
	}{
		{
			scenario:  "true to boolean",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(true),
		},

		{
			scenario:  "true to int32",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(1),
		},

		{
			scenario:  "true to int64",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(1),
		},

		{
			scenario:  "true to int96",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.Int96Type,
			toValue:   parquet.Int96Value(deprecated.Int96{0: 1}),
		},

		{
			scenario:  "true to float",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(1),
		},

		{
			scenario:  "true to double",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(1),
		},

		{
			scenario:  "true to byte array",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte{1}),
		},

		{
			scenario:  "true to fixed length byte array",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.FixedLenByteArrayType(4),
			toValue:   parquet.FixedLenByteArrayValue([]byte{1, 0, 0, 0}),
		},

		{
			scenario:  "true to string",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(true),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`true`)),
		},

		{
			scenario:  "false to boolean",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(false),
		},

		{
			scenario:  "false to int32",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(0),
		},

		{
			scenario:  "false to int64",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(0),
		},

		{
			scenario:  "false to int96",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.Int96Type,
			toValue:   parquet.Int96Value(deprecated.Int96{}),
		},

		{
			scenario:  "false to float",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(0),
		},

		{
			scenario:  "false to double",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(0),
		},

		{
			scenario:  "false to byte array",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte{0}),
		},

		{
			scenario:  "false to fixed length byte array",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.FixedLenByteArrayType(4),
			toValue:   parquet.FixedLenByteArrayValue([]byte{0, 0, 0, 0}),
		},

		{
			scenario:  "false to string",
			fromType:  parquet.BooleanType,
			fromValue: parquet.BooleanValue(false),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`false`)),
		},

		{
			scenario:  "int32 to true",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(10),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(true),
		},

		{
			scenario:  "int32 to false",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(0),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(false),
		},

		{
			scenario:  "int32 to int32",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(42),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(42),
		},

		{
			scenario:  "int32 to int64",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(-21),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(-21),
		},

		{
			scenario:  "legacy uint32 to int64",
			fromType:  convertedTypeOnly{parquet.Uint(32).Type()},
			fromValue: parquet.Int32Value(-1),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(math.MaxUint32),
		},

		{
			scenario:  "legacy uint64 to double",
			fromType:  convertedTypeOnly{parquet.Uint(64).Type()},
			fromValue: parquet.Int64Value(-1),
			toType:    parquet.DoubleType,
			toValue:   parquet.DoubleValue(math.MaxUint64),
		},

		{
			scenario:  "uint32 column buffer to int64",
			fromType:  parquet.Uint(32).Type().NewColumnBuffer(0, 1).Type(),
			fromValue: parquet.Int32Value(-1),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(math.MaxUint32),
		},

		{
			scenario:  "uint64 dictionary to string",
			fromType:  parquet.Uint(64).Type().NewDictionary(0, 0, encoding.Uint64Values(nil)).Type(),
			fromValue: parquet.Int64Value(-1),
			toType:    parquet.String().Type(),
			toValue:   parquet.ValueOf("18446744073709551615"),
		},

		{
			scenario:  "int32 to int96",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(123),
			toType:    parquet.Int96Type,
			toValue:   parquet.Int96Value(deprecated.Int96{0: 123}),
		},

		{
			scenario:  "int32 to float",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(9),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(9),
		},

		{
			scenario:  "int32 to double",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(100),
			toType:    parquet.DoubleType,
			toValue:   parquet.DoubleValue(100),
		},

		{
			scenario:  "int32 to byte array",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(1 << 8),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte{0, 1, 0, 0}),
		},

		{
			scenario:  "int32 to fixed length byte array",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(1 << 8),
			toType:    parquet.FixedLenByteArrayType(3),
			toValue:   parquet.FixedLenByteArrayValue([]byte{0, 1, 0}),
		},

		{
			scenario:  "int32 to string",
			fromType:  parquet.Int32Type,
			fromValue: parquet.Int32Value(12345),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`12345`)),
		},

		{
			scenario:  "int64 to true",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(10),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(true),
		},

		{
			scenario:  "int64 to false",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(0),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(false),
		},

		{
			scenario:  "int64 to int32",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(-21),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(-21),
		},

		{
			scenario:  "int64 to int64",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(42),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(42),
		},

		{
			scenario:  "int64 to int96",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(123),
			toType:    parquet.Int96Type,
			toValue:   parquet.Int96Value(deprecated.Int96{0: 123}),
		},

		{
			scenario:  "int64 to float",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(9),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(9),
		},

		{
			scenario:  "int64 to double",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(100),
			toType:    parquet.DoubleType,
			toValue:   parquet.DoubleValue(100),
		},

		{
			scenario:  "int64 to byte array",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(1 << 8),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte{0, 1, 0, 0, 0, 0, 0, 0}),
		},

		{
			scenario:  "int64 to fixed length byte array",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(1 << 8),
			toType:    parquet.FixedLenByteArrayType(3),
			toValue:   parquet.FixedLenByteArrayValue([]byte{0, 1, 0}),
		},

		{
			scenario:  "int64 to string",
			fromType:  parquet.Int64Type,
			fromValue: parquet.Int64Value(1234567890),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`1234567890`)),
		},

		{
			scenario:  "float to true",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(0.1),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(true),
		},

		{
			scenario:  "float to false",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(0),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(false),
		},

		{
			scenario:  "float to int32",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(9.9),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(9),
		},

		{
			scenario:  "float to int64",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(-1.5),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(-1),
		},

		{
			scenario:  "float to float",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(1.234),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(1.234),
		},

		{
			scenario:  "float to double",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(-0.5),
			toType:    parquet.DoubleType,
			toValue:   parquet.DoubleValue(-0.5),
		},

		{
			scenario:  "float to string",
			fromType:  parquet.FloatType,
			fromValue: parquet.FloatValue(0.125),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`0.125`)),
		},

		{
			scenario:  "double to true",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(0.1),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(true),
		},

		{
			scenario:  "double to false",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(0),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(false),
		},

		{
			scenario:  "double to int32",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(9.9),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(9),
		},

		{
			scenario:  "double to int64",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(-1.5),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(-1),
		},

		{
			scenario:  "double to float",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(1.234),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(1.234),
		},

		{
			scenario:  "double to double",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(-0.5),
			toType:    parquet.DoubleType,
			toValue:   parquet.DoubleValue(-0.5),
		},

		{
			scenario:  "double to string",
			fromType:  parquet.DoubleType,
			fromValue: parquet.DoubleValue(0.125),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`0.125`)),
		},

		{
			scenario:  "string to true",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`true`)),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(true),
		},

		{
			scenario:  "string to false",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`false`)),
			toType:    parquet.BooleanType,
			toValue:   parquet.BooleanValue(false),
		},

		{
			scenario:  "string to int32",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`-21`)),
			toType:    parquet.Int32Type,
			toValue:   parquet.Int32Value(-21),
		},

		{
			scenario:  "string to int64",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`42`)),
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(42),
		},

		{
			scenario:  "string to int96",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`123`)),
			toType:    parquet.Int96Type,
			toValue:   parquet.Int96Value(deprecated.Int96{0: 123}),
		},

		{
			scenario:  "string to fixed length byte array",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`deadbeef`)),
			toType:    parquet.FixedLenByteArrayType(4),
			toValue:   parquet.FixedLenByteArrayValue([]byte{0xde, 0xad, 0xbe, 0xef}),
		},

		{
			scenario:  "string too long for fixed length byte array",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`deadbeefca`)),
			toType:    parquet.FixedLenByteArrayType(4),
			wantErr:   parquet.ErrInvalidConversion,
		},

		{
			scenario:  "string too long for uuid",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(strings.Repeat("ab", 32))),
			toType:    parquet.UUID().Type(),
			wantErr:   parquet.ErrInvalidConversion,
		},

		{
			scenario:  "string to float",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`-0.5`)),
			toType:    parquet.FloatType,
			toValue:   parquet.FloatValue(-0.5),
		},

		{
			scenario:  "string to double",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`0.5`)),
			toType:    parquet.DoubleType,
			toValue:   parquet.DoubleValue(0.5),
		},

		{
			scenario:  "string to byte array",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`ABC`)),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte(`ABC`)),
		},

		{
			scenario:  "string to fixed length byte array",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`99B816772522447EBF76821A7C5ADF65`)),
			toType:    parquet.FixedLenByteArrayType(16),
			toValue: parquet.FixedLenByteArrayValue([]byte{
				0x99, 0xb8, 0x16, 0x77, 0x25, 0x22, 0x44, 0x7e,
				0xbf, 0x76, 0x82, 0x1a, 0x7c, 0x5a, 0xdf, 0x65,
			}),
		},

		{
			scenario:  "string to string",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`Hello World!`)),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`Hello World!`)),
		},

		{
			scenario:  "string to date",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`1970-01-03`)),
			toType:    parquet.Date().Type(),
			toValue:   parquet.Int32Value(2),
		},

		{
			scenario:  "string to millisecond time",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`12:34:56.789`)),
			toType:    parquet.Time(parquet.Millisecond).Type(),
			toValue:   parquet.Int32Value(45296789),
		},

		{
			scenario:  "string to microsecond time",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`12:34:56.789012`)),
			toType:    parquet.Time(parquet.Microsecond).Type(),
			toValue:   parquet.Int64Value(45296789012),
		},

		{
			scenario:  "string to nanosecond time",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`12:34:56.789012345`)),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(45296789012345),
		},

		{
			scenario:  "string to nanosecond time before midnight",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`23:59:59.999999999`)),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(86399999999999),
		},

		{
			scenario:  "string to nanosecond time short fraction",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`12:34:56.789`)),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(45296789000000),
		},

		{
			scenario:  "string to nanosecond time truncated fraction",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`12:34:56.7890123456`)),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(45296789012345),
		},

		{
			scenario:  "string to nanosecond time invalid clock",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`24:00:00`)),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			wantErr:   parquet.ErrInvalidConversion,
		},

		{
			scenario:  "nanosecond time to string",
			fromType:  parquet.Time(parquet.Nanosecond).Type(),
			fromValue: parquet.Int64Value(45296789012345),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`12:34:56.789012345`)),
		},

		{
			scenario:  "nanosecond time before midnight to string",
			fromType:  parquet.Time(parquet.Nanosecond).Type(),
			fromValue: parquet.Int64Value(86399999999999),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`23:59:59.999999999`)),
		},

		{
			scenario:  "millisecond timestamp to nanosecond time",
			fromType:  parquet.Timestamp(parquet.Millisecond).Type(),
			fromValue: parquet.Int64Value(1670888613123),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(85413123000000),
		},

		{
			scenario:  "microsecond timestamp to nanosecond time",
			fromType:  parquet.Timestamp(parquet.Microsecond).Type(),
			fromValue: parquet.Int64Value(1670888613123456),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(85413123456000),
		},

		{
			scenario:  "nanosecond timestamp to nanosecond time",
			fromType:  parquet.Timestamp(parquet.Nanosecond).Type(),
			fromValue: parquet.Int64Value(1670888613123456789),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(85413123456789),
		},

		{
			scenario:  "nanosecond timestamp to nanosecond time before epoch",
			fromType:  parquet.Timestamp(parquet.Nanosecond).Type(),
			fromValue: parquet.Int64Value(-1),
			toType:    parquet.Time(parquet.Nanosecond).Type(),
			toValue:   parquet.Int64Value(86399999999999),
		},

		{
			scenario:  "date to millisecond timestamp",
			fromType:  parquet.Date().Type(),
			fromValue: parquet.Int32Value(19338),
			toType:    parquet.Timestamp(parquet.Millisecond).Type(),
			toValue:   parquet.Int64Value(1670803200000),
		},

		{
			scenario:  "date to microsecond timestamp",
			fromType:  parquet.Date().Type(),
			fromValue: parquet.Int32Value(19338),
			toType:    parquet.Timestamp(parquet.Microsecond).Type(),
			toValue:   parquet.Int64Value(1670803200000000),
		},

		{
			scenario:  "date to string",
			fromType:  parquet.Date().Type(),
			fromValue: parquet.Int32Value(18995),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`2022-01-03`)),
		},

		{
			scenario:  "millisecond time to string",
			fromType:  parquet.Time(parquet.Millisecond).Type(),
			fromValue: parquet.Int32Value(45296789),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`12:34:56.789`)),
		},

		{
			scenario:  "microsecond time to string",
			fromType:  parquet.Time(parquet.Microsecond).Type(),
			fromValue: parquet.Int64Value(45296789012),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`12:34:56.789012`)),
		},

		{
			scenario:  "millisecond timestamp to date",
			fromType:  parquet.Timestamp(parquet.Millisecond).Type(),
			fromValue: parquet.Int64Value(1670888613000),
			toType:    parquet.Date().Type(),
			toValue:   parquet.Int32Value(19338),
		},

		{
			scenario:  "microsecond timestamp to date",
			fromType:  parquet.Timestamp(parquet.Microsecond).Type(),
			fromValue: parquet.Int64Value(1670888613000123),
			toType:    parquet.Date().Type(),
			toValue:   parquet.Int32Value(19338),
		},

		{
			scenario:  "millisecond timestamp to millisecond time",
			fromType:  parquet.Timestamp(parquet.Millisecond).Type(),
			fromValue: parquet.Int64Value(1670888613123),
			toType:    parquet.Time(parquet.Millisecond).Type(),
			toValue:   parquet.Int32Value(85413123),
		},

		{
			scenario:  "millisecond timestamp to micronsecond time",
			fromType:  parquet.Timestamp(parquet.Millisecond).Type(),
			fromValue: parquet.Int64Value(1670888613123),
			toType:    parquet.Time(parquet.Microsecond).Type(),
			toValue:   parquet.Int64Value(85413123000),
		},

		{
			scenario:  "microsecond timestamp to millisecond time",
			fromType:  parquet.Timestamp(parquet.Microsecond).Type(),
			fromValue: parquet.Int64Value(1670888613123456),
			toType:    parquet.Time(parquet.Millisecond).Type(),
			toValue:   parquet.Int32Value(85413123),
		},

		{
			scenario:  "microsecond timestamp to micronsecond time",
			fromType:  parquet.Timestamp(parquet.Microsecond).Type(),
			fromValue: parquet.Int64Value(1670888613123456),
			toType:    parquet.Time(parquet.Microsecond).Type(),
			toValue:   parquet.Int64Value(85413123456),
		},

		{
			scenario:  "micros to nanos",
			fromType:  usType,
			fromValue: usVal,
			toType:    nsType,
			toValue:   parquet.Int64Value(ns),
		},

		{
			scenario:  "millis to nanos",
			fromType:  msType,
			fromValue: msVal,
			toType:    nsType,
			toValue:   parquet.Int64Value(ns),
		},

		{
			scenario:  "nanos to micros",
			fromType:  nsType,
			fromValue: nsVal,
			toType:    usType,
			toValue:   parquet.Int64Value(us),
		},

		{
			scenario:  "nanos to nanos",
			fromType:  nsType,
			fromValue: nsVal,
			toType:    nsType,
			toValue:   parquet.Int64Value(ns),
		},

		{
			scenario:  "int64 to nanos",
			fromType:  parquet.Int64Type,
			fromValue: nsVal,
			toType:    nsType,
			toValue:   parquet.Int64Value(ns),
		},

		{
			scenario:  "int64 to int64",
			fromType:  parquet.Int64Type,
			fromValue: nsVal,
			toType:    parquet.Int64Type,
			toValue:   parquet.Int64Value(ns),
		},

		// JSON and BYTE_ARRAY conversions - regression test for type assertion bug
		// where jsonType.ConvertValue used *byteArrayType (pointer) but byteArrayType
		// is a value type, causing BYTE_ARRAY to JSON conversion to fail.
		{
			scenario:  "byte array to json",
			fromType:  parquet.ByteArrayType,
			fromValue: parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
			toType:    parquet.JSON().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
		},
		{
			scenario:  "json to byte array",
			fromType:  parquet.JSON().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
		},
		{
			scenario:  "string to json",
			fromType:  parquet.String().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
			toType:    parquet.JSON().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
		},
		{
			scenario:  "json to string",
			fromType:  parquet.JSON().Type(),
			fromValue: parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
			toType:    parquet.String().Type(),
			toValue:   parquet.ByteArrayValue([]byte(`{"key":"value"}`)),
		},

		// BSON conversions - same fix as JSON
		{
			scenario:  "byte array to bson",
			fromType:  parquet.ByteArrayType,
			fromValue: parquet.ByteArrayValue([]byte{0x05, 0x00, 0x00, 0x00, 0x00}),
			toType:    parquet.BSON().Type(),
			toValue:   parquet.ByteArrayValue([]byte{0x05, 0x00, 0x00, 0x00, 0x00}),
		},
		{
			scenario:  "bson to byte array",
			fromType:  parquet.BSON().Type(),
			fromValue: parquet.ByteArrayValue([]byte{0x05, 0x00, 0x00, 0x00, 0x00}),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte{0x05, 0x00, 0x00, 0x00, 0x00}),
		},

		// ENUM conversions - same fix as JSON
		{
			scenario:  "byte array to enum",
			fromType:  parquet.ByteArrayType,
			fromValue: parquet.ByteArrayValue([]byte("VALUE")),
			toType:    parquet.Enum().Type(),
			toValue:   parquet.ByteArrayValue([]byte("VALUE")),
		},
		{
			scenario:  "enum to byte array",
			fromType:  parquet.Enum().Type(),
			fromValue: parquet.ByteArrayValue([]byte("VALUE")),
			toType:    parquet.ByteArrayType,
			toValue:   parquet.ByteArrayValue([]byte("VALUE")),
		},
	}

	for _, test := range timestampConversionTests {
		t.Run(test.scenario, func(t *testing.T) {
			// Set levels to ensure that they are retained by the conversion.
			from := test.fromValue.Level(1, 2, 3)

			got, err := test.toType.ConvertValue(from, test.fromType)
			if test.wantErr != nil {
				if !errors.Is(err, test.wantErr) {
					t.Fatalf("converted value error mismatch:\nwant = %v\ngot  = %v", test.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}

			want := test.toValue.Level(1, 2, 3)
			if !parquet.DeepEqual(want, got) {
				t.Errorf("converted value mismatch:\nwant = %+v\ngot  = %+v", want, got)
			}
		})
	}
}

type unsetTimeUnit struct{}

func (unsetTimeUnit) Duration() time.Duration   { return time.Nanosecond }
func (unsetTimeUnit) TimeUnit() format.TimeUnit { return format.TimeUnit{} }

func TestConvertTimeUnits(t *testing.T) {
	units := []parquet.TimeUnit{parquet.Millisecond, parquet.Microsecond, parquet.Nanosecond, unsetTimeUnit{}}
	for _, fromAdjusted := range []bool{false, true} {
		for _, toAdjusted := range []bool{false, true} {
			for _, from := range units {
				for _, to := range units {
					t.Run(fmt.Sprintf("%T/%T/adjusted=%t/%t", from, to, fromAdjusted, toAdjusted), func(t *testing.T) {
						fromType := parquet.TimeAdjusted(from, fromAdjusted).Type()
						toType := parquet.TimeAdjusted(to, toAdjusted).Type()
						null := parquet.NullValue().Level(1, 0, 3)
						got, err := toType.ConvertValue(null, fromType)
						if err != nil {
							t.Fatal(err)
						}
						if !parquet.DeepEqual(got, null) {
							t.Errorf("converting null: got %v (%s), want null with original levels", got, got.Kind())
						}
						for _, duration := range []time.Duration{
							0, 1, time.Microsecond - 1, time.Microsecond, time.Microsecond + 1,
							time.Millisecond - 1, time.Millisecond, time.Millisecond + 1,
							12*time.Hour + 34*time.Minute + 56*time.Second + 789012345,
							24*time.Hour - 1,
						} {
							count := int64(duration / from.Duration())
							value := parquet.Int64Value(count)
							if fromType.Kind() == parquet.Int32 {
								value = parquet.Int32Value(int32(count))
							}
							wantCount := int64(duration.Truncate(from.Duration()) / to.Duration())
							want := parquet.Int64Value(wantCount)
							if toType.Kind() == parquet.Int32 {
								want = parquet.Int32Value(int32(wantCount))
							}
							got, err := toType.ConvertValue(value.Level(1, 2, 3), fromType)
							if err != nil {
								t.Fatal(err)
							}
							if !parquet.DeepEqual(got, want.Level(1, 2, 3)) {
								t.Fatalf("converting %s: got %v (%s), want %v (%s)", duration, got, got.Kind(), want, want.Kind())
							}
						}
					})
				}
			}
		}
	}
}

func TestReadTimeUnitConversion(t *testing.T) {
	type stored struct {
		Time int32 `parquet:"time,time(millisecond)"`
	}
	type converted struct {
		Time time.Duration `parquet:"time,time(microsecond)"`
	}
	var buf bytes.Buffer
	if err := parquet.Write(&buf, []stored{{Time: 1}}); err != nil {
		t.Fatal(err)
	}
	original, err := parquet.Read[stored](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(original) != 1 || original[0].Time != 1 {
		t.Fatalf("stored rows = %v, want [{1}]", original)
	}
	rows, err := parquet.Read[converted](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Time != time.Millisecond {
		t.Fatalf("converted rows = %v, want [{1ms}]", rows)
	}
}

func TestConvertTimeMillisInt32Range(t *testing.T) {
	to := parquet.Time(parquet.Millisecond).Type()

	// Counts that land on an int32 boundary stay bit-identical, including
	// the truncated fraction just inside the bound.
	fits := []struct {
		name string
		from parquet.TimeUnit
		v    int64
		want int32
	}{
		{name: "max int32", from: parquet.Microsecond, v: int64(math.MaxInt32) * 1000, want: math.MaxInt32},
		{name: "min int32", from: parquet.Microsecond, v: int64(math.MinInt32) * 1000, want: math.MinInt32},
		{name: "max int32 nanos", from: parquet.Nanosecond, v: int64(math.MaxInt32) * 1_000_000, want: math.MaxInt32},
		{name: "min int32 nanos", from: parquet.Nanosecond, v: int64(math.MinInt32) * 1_000_000, want: math.MinInt32},
		{name: "truncated max", from: parquet.Microsecond, v: (int64(math.MaxInt32)+1)*1000 - 1, want: math.MaxInt32},
		{name: "truncated min", from: parquet.Microsecond, v: (int64(math.MinInt32)-1)*1000 + 1, want: math.MinInt32},
	}
	for _, tc := range fits {
		t.Run(tc.name, func(t *testing.T) {
			from := parquet.Time(tc.from).Type()
			got, err := to.ConvertValue(parquet.Int64Value(tc.v).Level(1, 2, 3), from)
			if err != nil {
				t.Fatal(err)
			}
			want := parquet.Int32Value(tc.want).Level(1, 2, 3)
			if !parquet.DeepEqual(want, got) {
				t.Fatalf("got %#v, want %#v", got, want)
			}
		})
	}

	overflows := []struct {
		name string
		from parquet.TimeUnit
		v    int64
	}{
		{name: "int32 boundary", from: parquet.Nanosecond, v: 3000000000000000},
		{name: "max int32+1", from: parquet.Microsecond, v: (int64(math.MaxInt32) + 1) * 1000},
		{name: "negative bound", from: parquet.Microsecond, v: (int64(math.MinInt32) - 1) * 1000},
	}
	for _, tc := range overflows {
		t.Run(tc.name, func(t *testing.T) {
			from := parquet.Time(tc.from).Type()
			got, err := to.ConvertValue(parquet.Int64Value(tc.v).Level(1, 2, 3), from)
			if err == nil {
				t.Fatalf("got %v (%s), want ErrInvalidConversion", got, got.Kind())
			}
			if !errors.Is(err, parquet.ErrInvalidConversion) {
				t.Fatalf("error = %v, want ErrInvalidConversion", err)
			}
			if !strings.HasPrefix(err.Error(), "TIME to TIME:") {
				t.Fatalf("error = %q, want TIME to TIME", err)
			}
		})
	}
}

func TestConvertTimeOverflowLabel(t *testing.T) {
	from := parquet.Time(parquet.Microsecond).Type()
	to := parquet.Time(parquet.Nanosecond).Type()
	for _, v := range []int64{math.MaxInt64, math.MinInt64} {
		t.Run(fmt.Sprintf("%d", v), func(t *testing.T) {
			_, err := to.ConvertValue(parquet.Int64Value(v), from)
			if !errors.Is(err, parquet.ErrInvalidConversion) {
				t.Fatalf("error = %v, want ErrInvalidConversion", err)
			}
			if !strings.HasPrefix(err.Error(), "TIME to TIME:") {
				t.Fatalf("error = %q, want TIME to TIME", err)
			}
		})
	}
}

func TestMissingColumnChunk(t *testing.T) {
	type stringRow struct{ StringVal string }
	schema := parquet.SchemaOf(&stringRow{})
	buffer := parquet.NewGenericBuffer[stringRow](schema)
	if _, err := buffer.Write([]stringRow{{"hello"}, {"world"}}); err != nil {
		t.Fatal(err)
	}

	type boolRow struct{ BoolValue bool }
	conv := convertMissingColumn{
		schema: parquet.SchemaOf(&boolRow{}),
	}
	boolRowGroup := parquet.ConvertRowGroup(buffer, conv)
	chunk := boolRowGroup.ColumnChunks()[0]

	t.Run("chunk values", func(t *testing.T) {
		if chunk.NumValues() != buffer.NumRows() {
			t.Fatal("chunk values mismatch, got", chunk.NumValues(), "want", buffer.NumRows())
		}
	})

	t.Run("slice page", func(t *testing.T) {
		page, err := chunk.Pages().ReadPage()
		if err != nil {
			t.Fatal(err)
		}

		if page.NumValues() != buffer.NumRows() {
			t.Fatalf("page size mismatch: want = %d, got = %d", buffer.NumRows(), page.NumValues())
		}
		if size := page.Slice(0, 1).NumValues(); size != 1 {
			t.Fatalf("page slice size mismatch: want = %d, got = %d", 1, size)
		}
	})
}

type convertMissingColumn struct {
	schema *parquet.Schema
}

func (m convertMissingColumn) Column(_ int) int                        { return -1 }
func (m convertMissingColumn) Schema() *parquet.Schema                 { return m.schema }
func (m convertMissingColumn) Convert(rows []parquet.Row) (int, error) { return len(rows), nil }

func TestConvertRowGroupColumnIndexes(t *testing.T) {
	type OriginalSchema struct {
		A int64  `parquet:"a"`
		B string `parquet:"b"`
		C bool   `parquet:"c"`
	}

	type TargetSchema struct {
		A int64  `parquet:"a"`
		C bool   `parquet:"c"`
		B string `parquet:"b"`
	}

	originalSchema := parquet.SchemaOf(&OriginalSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[OriginalSchema](originalSchema)
	if _, err := buffer.Write([]OriginalSchema{
		{A: 1, B: "hello", C: true},
		{A: 2, B: "world", C: false},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, originalSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	chunks := convertedRowGroup.ColumnChunks()

	if len(chunks) != 3 {
		t.Fatalf("expected 3 column chunks, got %d", len(chunks))
	}

	expectedColumns := []struct {
		name          string
		columnIndex   int
		originalIndex int
	}{
		{"a", 0, 0},
		{"b", 1, 1},
		{"c", 2, 2},
	}

	for _, expected := range expectedColumns {
		chunk := chunks[expected.columnIndex]
		gotColumnIndex := chunk.Column()

		if gotColumnIndex != expected.columnIndex {
			t.Errorf("column %q at position %d: Column() returned %d, want %d",
				expected.name, expected.columnIndex, gotColumnIndex, expected.columnIndex)
		}
	}
}

func TestConvertRowGroupValueColumnIndexes(t *testing.T) {
	type OriginalSchema struct {
		ID       int64   `parquet:"id"`
		Required string  `parquet:"required"`
		Optional *string `parquet:"optional,optional"`
	}

	type TargetSchema struct {
		ID       int64   `parquet:"id"`
		Optional *string `parquet:"optional,optional"`
		Required string  `parquet:"required"`
	}

	originalSchema := parquet.SchemaOf(&OriginalSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	optionalValue := "test"
	buffer := parquet.NewGenericBuffer[OriginalSchema](originalSchema)
	if _, err := buffer.Write([]OriginalSchema{
		{ID: 1, Required: "value1", Optional: &optionalValue},
		{ID: 2, Required: "value2", Optional: nil},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, originalSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	chunks := convertedRowGroup.ColumnChunks()

	if len(chunks) != 3 {
		t.Fatalf("expected 3 column chunks, got %d", len(chunks))
	}

	for chunkIndex, chunk := range chunks {
		pages := chunk.Pages()
		defer pages.Close()

		for {
			page, err := pages.ReadPage()
			if err != nil {
				break
			}

			reader := page.Values()
			values := make([]parquet.Value, 1024)

			for {
				n, err := reader.ReadValues(values)
				for i := range n {
					gotColumnIndex := values[i].Column()
					if gotColumnIndex != chunkIndex {
						t.Errorf("chunk %d: value has columnIndex %d, want %d",
							chunkIndex, gotColumnIndex, chunkIndex)
					}
				}

				if err != nil {
					break
				}
			}
		}
	}
}

func TestConvertRowGroupWithMissingColumns(t *testing.T) {
	type OriginalSchema struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	type TargetSchema struct {
		ID    int64   `parquet:"id"`
		Extra *string `parquet:"extra,optional"`
		Name  string  `parquet:"name"`
	}

	originalSchema := parquet.SchemaOf(&OriginalSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[OriginalSchema](originalSchema)
	if _, err := buffer.Write([]OriginalSchema{
		{ID: 1, Name: "first"},
		{ID: 2, Name: "second"},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, originalSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	chunks := convertedRowGroup.ColumnChunks()

	if len(chunks) != 3 {
		t.Fatalf("expected 3 column chunks, got %d", len(chunks))
	}

	for chunkIndex, chunk := range chunks {
		gotColumnIndex := chunk.Column()
		if gotColumnIndex != chunkIndex {
			t.Errorf("chunk %d: Column() returned %d, want %d",
				chunkIndex, gotColumnIndex, chunkIndex)
		}

		pages := chunk.Pages()
		defer pages.Close()

		for {
			page, err := pages.ReadPage()
			if err != nil {
				break
			}

			reader := page.Values()
			values := make([]parquet.Value, 1024)

			for {
				n, err := reader.ReadValues(values)
				for i := range n {
					gotValueColumnIndex := values[i].Column()
					if gotValueColumnIndex != chunkIndex {
						t.Errorf("chunk %d: value has columnIndex %d, want %d",
							chunkIndex, gotValueColumnIndex, chunkIndex)
					}
				}

				if err != nil {
					break
				}
			}
		}
	}
}

// TestConvertMissingRequiredColumnDirect tests direct page reading
func TestConvertMissingRequiredColumnDirect(t *testing.T) {
	type SourceSchema struct {
		ID int64 `parquet:"id"`
	}

	type TargetSchema struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{{ID: 1}, {ID: 2}}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	chunks := convertedRowGroup.ColumnChunks()

	if len(chunks) != 2 {
		t.Fatalf("expected 2 chunks, got %d", len(chunks))
	}

	// Log all chunks
	for i, chunk := range chunks {
		t.Logf("Chunk %d: column=%d, type=%v", i, chunk.Column(), chunk.Type())
	}

	// Read from the Name column directly (index 1)
	nameChunk := chunks[1]
	t.Logf("Name chunk type: %v, kind: %v", nameChunk.Type(), nameChunk.Type().Kind())

	pages := nameChunk.Pages()
	defer pages.Close()

	page, err := pages.ReadPage()
	if err != nil {
		t.Fatal("error reading page:", err)
	}

	reader := page.Values()
	values := make([]parquet.Value, 10)
	n, err := reader.ReadValues(values)
	t.Logf("Read %d values from missing column, err=%v", n, err)
	for i := range n {
		t.Logf("  value[%d]: col=%d, isNull=%v, kind=%v, bytes=%q", i, values[i].Column(), values[i].IsNull(), values[i].Kind(), values[i].ByteArray())
	}
}

// TestConvertMissingRequiredColumn tests that missing required columns produce zero/default values
func TestConvertMissingRequiredColumn(t *testing.T) {
	type SourceSchema struct {
		ID int64 `parquet:"id"`
	}

	type TargetSchema struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"` // Missing required column should get empty string
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{ID: 1},
		{ID: 2},
		{ID: 3},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	rows := convertedRowGroup.Rows()
	defer rows.Close()

	rowBuf := make([]parquet.Row, 1)
	expectedNames := []string{"", "", ""} // Empty strings for missing required column
	expectedIDs := []int64{1, 2, 3}

	for i := range 3 {
		n, err := rows.ReadRows(rowBuf)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("expected 1 row, got %d", n)
		}

		row := rowBuf[0]
		var result TargetSchema
		if err := targetSchema.Reconstruct(&result, row); err != nil {
			t.Fatal(err)
		}

		expected := TargetSchema{ID: expectedIDs[i], Name: expectedNames[i]}
		if !reflect.DeepEqual(result, expected) {
			t.Errorf("row %d: expected %+v, got %+v", i, expected, result)
		}

		// Check values directly for levels
		nameColumnIndex := 1 // "name" is second column
		var foundNameValue bool
		for _, val := range row {
			if val.Column() == nameColumnIndex {
				foundNameValue = true
				// Required field should have definitionLevel == maxDefinitionLevel
				// For a required field at root, maxDefinitionLevel should be 0
				// But if it's part of the schema, check it produces a zero value
				if val.IsNull() {
					t.Errorf("row %d: missing required field should not be null", i)
				}
				// Value should be empty string (zero value for string)
				if val.String() != "" {
					t.Errorf("row %d: expected empty string, got %q", i, val.String())
				}
			}
		}
		if !foundNameValue {
			t.Errorf("row %d: did not find value for name column", i)
		}
	}
}

// TestConvertMissingOptionalColumn tests that missing optional columns produce nulls
func TestConvertMissingOptionalColumn(t *testing.T) {
	type SourceSchema struct {
		ID int64 `parquet:"id"`
	}

	type TargetSchema struct {
		ID      int64   `parquet:"id"`
		Comment *string `parquet:"comment,optional"` // Missing optional column should be null
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{ID: 1},
		{ID: 2},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	rows := convertedRowGroup.Rows()
	defer rows.Close()

	rowBuf := make([]parquet.Row, 1)

	for i := range 2 {
		n, err := rows.ReadRows(rowBuf)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("expected 1 row, got %d", n)
		}

		row := rowBuf[0]
		var result TargetSchema
		if err := targetSchema.Reconstruct(&result, row); err != nil {
			t.Fatal(err)
		}

		expected := TargetSchema{ID: int64(i + 1), Comment: nil}
		if !reflect.DeepEqual(result, expected) {
			t.Errorf("row %d: expected %+v, got %+v", i, expected, result)
		}

		// Check values directly for levels
		commentColumnIndex := 1 // "comment" is second column
		for _, val := range row {
			if val.Column() == commentColumnIndex {
				// Optional field should have null value
				// definitionLevel < maxDefinitionLevel indicates null
				if !val.IsNull() {
					t.Errorf("row %d: missing optional field should be null", i)
				}
			}
		}
	}
}

// TestConvertMissingRequiredInRepeatedGroup tests missing required column in a repeated group
func TestConvertMissingRequiredInRepeatedGroup(t *testing.T) {
	type Item struct {
		X int32 `parquet:"x"`
	}

	type ItemWithY struct {
		X int32 `parquet:"x"`
		Y int32 `parquet:"y"` // Missing required field should get zero value
	}

	type SourceSchema struct {
		Items []Item `parquet:"items"`
	}

	type TargetSchema struct {
		Items []ItemWithY `parquet:"items"`
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{Items: []Item{{X: 1}, {X: 2}, {X: 3}}}, // 3 items in first row
		{Items: []Item{{X: 4}}},                 // 1 item in second row
		{Items: []Item{}},                       // 0 items in third row
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	rows := convertedRowGroup.Rows()
	defer rows.Close()

	rowBuf := make([]parquet.Row, 1)

	// Row 0: 3 items
	n, err := rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	}
	var result TargetSchema
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow0 := TargetSchema{
		Items: []ItemWithY{{X: 1, Y: 0}, {X: 2, Y: 0}, {X: 3, Y: 0}},
	}
	if !reflect.DeepEqual(result, expectedRow0) {
		t.Errorf("row 0: expected %+v, got %+v", expectedRow0, result)
	}

	// Verify repetition and definition levels match between X and Y columns
	row := rowBuf[0]
	xValues := []parquet.Value{}
	yValues := []parquet.Value{}
	for _, val := range row {
		if val.Column() == 0 { // X column
			xValues = append(xValues, val)
		} else if val.Column() == 1 { // Y column
			yValues = append(yValues, val)
		}
	}
	if len(xValues) != len(yValues) {
		t.Errorf("row 0: X column has %d values, Y column has %d values", len(xValues), len(yValues))
	}
	for i := range xValues {
		if xValues[i].RepetitionLevel() != yValues[i].RepetitionLevel() {
			t.Errorf("row 0, value %d: X repLevel=%d, Y repLevel=%d (should match)",
				i, xValues[i].RepetitionLevel(), yValues[i].RepetitionLevel())
		}
		if xValues[i].DefinitionLevel() != yValues[i].DefinitionLevel() {
			t.Errorf("row 0, value %d: X defLevel=%d, Y defLevel=%d (should match for required fields)",
				i, xValues[i].DefinitionLevel(), yValues[i].DefinitionLevel())
		}
	}

	// Row 1: 1 item
	n, err = rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow1 := TargetSchema{
		Items: []ItemWithY{{X: 4, Y: 0}},
	}
	if !reflect.DeepEqual(result, expectedRow1) {
		t.Errorf("row 1: expected %+v, got %+v", expectedRow1, result)
	}

	// Row 2: 0 items
	n, err = rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow2 := TargetSchema{
		Items: []ItemWithY{},
	}
	if !reflect.DeepEqual(result, expectedRow2) {
		t.Errorf("row 2: expected %+v, got %+v", expectedRow2, result)
	}
}

// TestConvertMissingOptionalInRepeatedGroup tests missing optional column in a repeated group
func TestConvertMissingOptionalInRepeatedGroup(t *testing.T) {
	type Item struct {
		X int32 `parquet:"x"`
	}

	type ItemWithY struct {
		X int32  `parquet:"x"`
		Y *int32 `parquet:"y,optional"` // Missing optional field should be null
	}

	type SourceSchema struct {
		Items []Item `parquet:"items"`
	}

	type TargetSchema struct {
		Items []ItemWithY `parquet:"items"`
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{Items: []Item{{X: 1}, {X: 2}}},
		{Items: []Item{{X: 3}}},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	rows := convertedRowGroup.Rows()
	defer rows.Close()

	rowBuf := make([]parquet.Row, 1)

	// Row 0: 2 items
	n, err := rows.ReadRows(rowBuf)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	}
	var result TargetSchema
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow0 := TargetSchema{
		Items: []ItemWithY{{X: 1, Y: nil}, {X: 2, Y: nil}},
	}
	if !reflect.DeepEqual(result, expectedRow0) {
		t.Errorf("row 0: expected %+v, got %+v", expectedRow0, result)
	}

	// Verify repetition levels match, but definition levels indicate NULL
	row := rowBuf[0]
	xValues := []parquet.Value{}
	yValues := []parquet.Value{}
	for _, val := range row {
		if val.Column() == 0 { // X column
			xValues = append(xValues, val)
		} else if val.Column() == 1 { // Y column
			yValues = append(yValues, val)
		}
	}
	if len(xValues) != len(yValues) {
		t.Errorf("row 0: X column has %d values, Y column has %d values", len(xValues), len(yValues))
	}
	for i := range xValues {
		if xValues[i].RepetitionLevel() != yValues[i].RepetitionLevel() {
			t.Errorf("row 0, value %d: X repLevel=%d, Y repLevel=%d (should match)",
				i, xValues[i].RepetitionLevel(), yValues[i].RepetitionLevel())
		}
		// For optional fields, Y should be NULL (isNull=true)
		if !yValues[i].IsNull() {
			t.Errorf("row 0, value %d: Y value should be NULL", i)
		}
	}
}

// TestConvertMissingOptionalInRepeatedGroupWithOptionalAdjacent tests missing optional column
// where the adjacent column is also optional
func TestConvertMissingOptionalInRepeatedGroupWithOptionalAdjacent(t *testing.T) {
	type Item struct {
		X *int32 `parquet:"x,optional"`
	}

	type ItemWithY struct {
		X *int32 `parquet:"x,optional"`
		Y *int32 `parquet:"y,optional"` // Missing optional field should be null
	}

	type SourceSchema struct {
		Items []Item `parquet:"items"`
	}

	type TargetSchema struct {
		Items []ItemWithY `parquet:"items"`
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	// Create test data with a mix of present and null values for X
	x1 := int32(1)
	x3 := int32(3)
	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{Items: []Item{{X: &x1}, {X: nil}, {X: &x3}}}, // Row 0: 3 items (some with null X)
		{Items: []Item{{X: nil}}},                     // Row 1: 1 item with null X
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	rows := convertedRowGroup.Rows()
	defer rows.Close()

	rowBuf := make([]parquet.Row, 1)

	// Row 0: 3 items
	n, err := rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	}
	var result TargetSchema
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}

	expectedRow0 := TargetSchema{
		Items: []ItemWithY{{X: &x1, Y: nil}, {X: nil, Y: nil}, {X: &x3, Y: nil}},
	}
	if !reflect.DeepEqual(result, expectedRow0) {
		t.Errorf("row 0: expected %+v, got %+v", expectedRow0, result)
	}

	// Verify repetition levels match between X and Y
	row := rowBuf[0]
	xValues := []parquet.Value{}
	yValues := []parquet.Value{}
	for _, val := range row {
		if val.Column() == 0 { // X column
			xValues = append(xValues, val)
		} else if val.Column() == 1 { // Y column
			yValues = append(yValues, val)
		}
	}
	if len(xValues) != len(yValues) {
		t.Errorf("row 0: X column has %d values, Y column has %d values", len(xValues), len(yValues))
	}
	for i := range xValues {
		if xValues[i].RepetitionLevel() != yValues[i].RepetitionLevel() {
			t.Errorf("row 0, value %d: X repLevel=%d, Y repLevel=%d (should match)",
				i, xValues[i].RepetitionLevel(), yValues[i].RepetitionLevel())
		}
		// Y should always be NULL
		if !yValues[i].IsNull() {
			t.Errorf("row 0, value %d: Y value should be NULL", i)
		}
		// When X is null, Y should also be null at the same level
		// When X is present, Y should be null at the leaf level
		if xValues[i].IsNull() {
			// Both should be null, definition levels should match
			if xValues[i].DefinitionLevel() != yValues[i].DefinitionLevel() {
				t.Errorf("row 0, value %d: when X is null, defLevels should match: X=%d, Y=%d",
					i, xValues[i].DefinitionLevel(), yValues[i].DefinitionLevel())
			}
		}
	}

	// Row 1: 1 item with null X
	n, err = rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow1 := TargetSchema{
		Items: []ItemWithY{{X: nil, Y: nil}},
	}
	if !reflect.DeepEqual(result, expectedRow1) {
		t.Errorf("row 1: expected %+v, got %+v", expectedRow1, result)
	}
}

// TestConvertMissingRequiredInRepeatedGroupWithOptionalAdjacent tests missing required column
// where the adjacent column is optional
func TestConvertMissingRequiredInRepeatedGroupWithOptionalAdjacent(t *testing.T) {
	type Item struct {
		X *int32 `parquet:"x,optional"`
	}

	type ItemWithY struct {
		X *int32 `parquet:"x,optional"`
		Y int32  `parquet:"y"` // Missing required field should get zero value
	}

	type SourceSchema struct {
		Items []Item `parquet:"items"`
	}

	type TargetSchema struct {
		Items []ItemWithY `parquet:"items"`
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	// Create test data with a mix of present and null values for X
	x1 := int32(1)
	x3 := int32(3)
	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{Items: []Item{{X: &x1}, {X: nil}, {X: &x3}}}, // Row 0: 3 items (some with null X)
		{Items: []Item{{X: nil}}},                     // Row 1: 1 item with null X
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	rows := convertedRowGroup.Rows()
	defer rows.Close()

	rowBuf := make([]parquet.Row, 1)

	// Row 0: 3 items
	n, err := rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1 row, got %d", n)
	}
	var result TargetSchema
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow0 := TargetSchema{
		Items: []ItemWithY{{X: &x1, Y: 0}, {X: nil, Y: 0}, {X: &x3, Y: 0}},
	}
	if !reflect.DeepEqual(result, expectedRow0) {
		t.Errorf("row 0: expected %+v, got %+v", expectedRow0, result)
	}

	// Verify repetition levels match between X and Y
	row := rowBuf[0]
	xValues := []parquet.Value{}
	yValues := []parquet.Value{}
	for _, val := range row {
		if val.Column() == 0 { // X column
			xValues = append(xValues, val)
		} else if val.Column() == 1 { // Y column
			yValues = append(yValues, val)
		}
	}
	if len(xValues) != len(yValues) {
		t.Errorf("row 0: X column has %d values, Y column has %d values", len(xValues), len(yValues))
	}
	for i := range xValues {
		if xValues[i].RepetitionLevel() != yValues[i].RepetitionLevel() {
			t.Errorf("row 0, value %d: X repLevel=%d, Y repLevel=%d (should match)",
				i, xValues[i].RepetitionLevel(), yValues[i].RepetitionLevel())
		}
		// Y is required, so should always be non-null
		if yValues[i].IsNull() {
			t.Errorf("row 0, value %d: Y should not be NULL (required field)", i)
		}
		// Y should have value 0
		if yValues[i].Int32() != 0 {
			t.Errorf("row 0, value %d: expected Y=0, got %d", i, yValues[i].Int32())
		}
	}

	// Row 1: 1 item with null X
	n, err = rows.ReadRows(rowBuf)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if err := targetSchema.Reconstruct(&result, rowBuf[0]); err != nil {
		t.Fatal(err)
	}
	expectedRow1 := TargetSchema{
		Items: []ItemWithY{{X: nil, Y: 0}},
	}
	if !reflect.DeepEqual(result, expectedRow1) {
		t.Errorf("row 1: expected %+v, got %+v", expectedRow1, result)
	}
}

// TestConvertMissingColumnSliceWithAdjacentPages tests that when slicing a missing page
// with adjacent pages (for level mirroring), the adjacent reader is properly seeked.
// This is a regression test for a bug where slicing a missing page didn't seek the adjacent reader.
func TestConvertMissingColumnSliceWithAdjacentPages(t *testing.T) {
	// Source schema has ID and Name columns
	type SourceSchema struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	// Target schema has ID, Name, and Extra columns
	// Extra is missing in source, so it needs to mirror levels from adjacent columns
	type TargetSchema struct {
		ID    int64  `parquet:"id"`
		Extra string `parquet:"extra"` // Missing column that will need adjacent pages
		Name  string `parquet:"name"`
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	// Create test data with multiple rows
	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	testData := []SourceSchema{
		{ID: 1, Name: "first"},
		{ID: 2, Name: "second"},
		{ID: 3, Name: "third"},
		{ID: 4, Name: "fourth"},
		{ID: 5, Name: "fifth"},
	}
	if _, err := buffer.Write(testData); err != nil {
		t.Fatal(err)
	}

	// Convert to target schema
	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	chunks := convertedRowGroup.ColumnChunks()

	if len(chunks) != 3 {
		t.Fatalf("expected 3 column chunks, got %d", len(chunks))
	}

	// Get the Extra column chunk (index 1) - this should be a missing column
	extraChunk := chunks[1]

	// Read the page from the missing column
	pages := extraChunk.Pages()
	defer pages.Close()

	page, err := pages.ReadPage()
	if err != nil {
		t.Fatal("error reading page:", err)
	}

	// Test slicing the page at different offsets
	testCases := []struct {
		name  string
		start int64
		end   int64
		want  int
	}{
		{"slice first row", 0, 1, 1},
		{"slice middle rows", 1, 3, 2},
		{"slice last row", 4, 5, 1},
		{"slice multiple rows from middle", 2, 5, 3},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Slice the page
			slicedPage := page.Slice(tc.start, tc.end)

			// Verify the slice has the correct number of values
			if slicedPage.NumValues() != tc.end-tc.start {
				t.Errorf("sliced page NumValues: got %d, want %d",
					slicedPage.NumValues(), tc.end-tc.start)
			}

			// Read values from the sliced page
			reader := slicedPage.Values()
			values := make([]parquet.Value, 10)
			totalRead := 0

			for {
				n, err := reader.ReadValues(values)
				if n > 0 {
					// Verify that we can read the values and they have proper column indices
					for i := range n {
						if values[i].Column() != 1 { // Extra column is at index 1
							t.Errorf("value has wrong column index: got %d, want 1",
								values[i].Column())
						}
						// Missing required column should produce empty strings
						if !values[i].IsNull() && values[i].String() != "" {
							t.Errorf("missing required column should produce empty string, got %q",
								values[i].String())
						}
					}
					totalRead += n
				}
				if err != nil {
					break
				}
			}

			if totalRead != tc.want {
				t.Errorf("read wrong number of values: got %d, want %d",
					totalRead, tc.want)
			}
		})
	}
}

// TestConvertMissingColumnSliceWithOptionalAdjacent tests slicing when the adjacent
// column has optional values, ensuring levels are still properly mirrored
func TestConvertMissingColumnSliceWithOptionalAdjacent(t *testing.T) {
	type SourceSchema struct {
		ID    int64   `parquet:"id"`
		Value *string `parquet:"value,optional"` // Optional field with some nulls
	}

	type TargetSchema struct {
		ID      int64   `parquet:"id"`
		Value   *string `parquet:"value,optional"`
		Missing string  `parquet:"missing"` // Missing required column
	}

	sourceSchema := parquet.SchemaOf(&SourceSchema{})
	targetSchema := parquet.SchemaOf(&TargetSchema{})

	// Create test data with mix of null and non-null values
	val1 := "first"
	val3 := "third"
	val5 := "fifth"

	buffer := parquet.NewGenericBuffer[SourceSchema](sourceSchema)
	if _, err := buffer.Write([]SourceSchema{
		{ID: 1, Value: &val1},
		{ID: 2, Value: nil},
		{ID: 3, Value: &val3},
		{ID: 4, Value: nil},
		{ID: 5, Value: &val5},
		{ID: 6, Value: nil},
	}); err != nil {
		t.Fatal(err)
	}

	conversion, err := parquet.Convert(targetSchema, sourceSchema)
	if err != nil {
		t.Fatal(err)
	}

	convertedRowGroup := parquet.ConvertRowGroup(buffer, conversion)
	chunks := convertedRowGroup.ColumnChunks()

	if len(chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(chunks))
	}

	// Get the missing column chunk
	missingChunk := chunks[2] // Missing column

	// Read the page from the missing column
	pages := missingChunk.Pages()
	defer pages.Close()

	page, err := pages.ReadPage()
	if err != nil {
		t.Fatal("error reading page:", err)
	}

	// Test slicing at different offsets to ensure adjacent reader seeking works
	testCases := []struct {
		name  string
		start int64
		end   int64
		want  int
	}{
		{"slice first two rows", 0, 2, 2},
		{"slice middle rows", 2, 4, 2},
		{"slice last two rows", 4, 6, 2},
		{"slice across null boundary", 1, 5, 4},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Slice the page
			slicedPage := page.Slice(tc.start, tc.end)

			// Verify the slice has the correct number of values
			if slicedPage.NumValues() != tc.end-tc.start {
				t.Errorf("sliced page NumValues: got %d, want %d",
					slicedPage.NumValues(), tc.end-tc.start)
			}

			// Read values from the sliced page
			reader := slicedPage.Values()
			values := make([]parquet.Value, 10)
			totalRead := 0

			for {
				n, err := reader.ReadValues(values)
				if n > 0 {
					// Verify that we can read the values and they have proper column indices
					for i := range n {
						if values[i].Column() != 2 { // Missing column is at index 2
							t.Errorf("value has wrong column index: got %d, want 2",
								values[i].Column())
						}
						// Missing required column should produce empty strings
						if !values[i].IsNull() && values[i].String() != "" {
							t.Errorf("missing required column should produce empty string, got %q",
								values[i].String())
						}
					}
					totalRead += n
				}
				if err != nil {
					break
				}
			}

			if totalRead != tc.want {
				t.Errorf("read wrong number of values: got %d, want %d",
					totalRead, tc.want)
			}
		})
	}
}

func BenchmarkConvertLargeSchemaDifferent(b *testing.B) {
	const numColumns = 30000
	const numCommonColumns = 25000 // 25k columns in common, 5k different

	// Build two schemas with many columns, but with some differences
	toFields := make(parquet.Group)
	fromFields := make(parquet.Group)

	for i := range numColumns {
		var toFieldName, fromFieldName string
		var fieldNode parquet.Node

		if i < numCommonColumns {
			// Common columns
			toFieldName = fmt.Sprintf("field_%d", i)
			fromFieldName = toFieldName
		} else {
			// Different columns for to vs from
			toFieldName = fmt.Sprintf("to_field_%d", i)
			fromFieldName = fmt.Sprintf("from_field_%d", i)
		}

		// Alternate between different types
		switch i % 5 {
		case 0:
			fieldNode = parquet.Int(64)
		case 1:
			fieldNode = parquet.String()
		case 2:
			fieldNode = parquet.Int(32)
		case 3:
			fieldNode = parquet.Leaf(parquet.DoubleType)
		case 4:
			fieldNode = parquet.Leaf(parquet.BooleanType)
		}

		toFields[toFieldName] = fieldNode
		fromFields[fromFieldName] = fieldNode
	}

	toSchema := parquet.NewSchema("benchmark", toFields)
	fromSchema := parquet.NewSchema("benchmark", fromFields)

	b.ResetTimer()
	for b.Loop() {
		_, err := parquet.Convert(toSchema, fromSchema)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConvertMissingRequiredInRepeatedGroup(b *testing.B) {
	for _, width := range []int{1, 24} {
		b.Run(fmt.Sprint(width), func(b *testing.B) {
			from, to := make(parquet.Group), make(parquet.Group)
			for i := range width {
				name := fmt.Sprintf("items_%02d", i)
				from[name] = parquet.Repeated(parquet.Group{"x": parquet.Int(32)})
				to[name] = parquet.Repeated(parquet.Group{"x": parquet.Int(32), "y": parquet.Int(32)})
			}
			fromSchema := parquet.NewSchema("source", from)
			toSchema := parquet.NewSchema("target", to)
			for b.Loop() {
				if _, err := parquet.Convert(toSchema, fromSchema); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func shreddedVariant(node parquet.Node) parquet.Node {
	n, err := parquet.ShreddedVariant(node)
	if err != nil {
		panic(err)
	}
	return n
}

func TestConvertVariant(t *testing.T) {
	t.Run("identical unshredded variant", func(t *testing.T) {
		schema := parquet.NewSchema("test", parquet.Group{
			"data": parquet.Variant(),
		})
		conv, err := parquet.Convert(schema, schema)
		if err != nil {
			t.Fatal(err)
		}
		// Identity conversion for identical schemas
		if conv.Column(0) != 0 {
			t.Errorf("column 0 mapping: got %d, want 0", conv.Column(0))
		}
		if conv.Column(1) != 1 {
			t.Errorf("column 1 mapping: got %d, want 1", conv.Column(1))
		}
	})

	t.Run("identical shredded variant", func(t *testing.T) {
		schema := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.String()),
		})
		conv, err := parquet.Convert(schema, schema)
		if err != nil {
			t.Fatal(err)
		}
		// Identity: metadata(0), value(1), typed_value(2)
		for i := range 3 {
			if conv.Column(i) != i {
				t.Errorf("column %d mapping: got %d, want %d", i, conv.Column(i), i)
			}
		}
	})

	t.Run("unshredded to shredded variant", func(t *testing.T) {
		// Source: Variant() → metadata (required ByteArray), value (required ByteArray)
		// Target: ShreddedVariant(String()) → metadata (required), typed_value (optional String), value (optional ByteArray)
		from := parquet.NewSchema("test", parquet.Group{
			"data": parquet.Variant(),
		})
		to := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.String()),
		})

		conv, err := parquet.Convert(to, from)
		if err != nil {
			t.Fatal(err)
		}

		// Target columns (canonical variant order within the group):
		//   0: metadata (required ByteArray) — maps from source 0
		//   1: value (optional ByteArray) — maps from source 1
		//   2: typed_value (optional String) — missing from source; uses
		//      metadata (col 0) as a structural template for def/rep levels,
		//      but actual values are null
		if got := conv.Column(0); got != 0 {
			t.Errorf("metadata column mapping: got %d, want 0", got)
		}
		if got := conv.Column(1); got != 1 {
			t.Errorf("value column mapping: got %d, want 1", got)
		}
	})

	t.Run("shredded variant with extra typed_value columns", func(t *testing.T) {
		// Source has String typed_value, target adds Int32 typed_value
		from := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.String()),
		})
		to := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.Group{
				"name": parquet.String(),
				"age":  parquet.Leaf(parquet.Int32Type),
			}),
		})

		conv, err := parquet.Convert(to, from)
		if err != nil {
			t.Fatal(err)
		}

		// Conversion should succeed without panicking — variant's leaf columns
		// (ByteArray for metadata/value, Int32/String for typed_value) are all
		// standard types handled by the normal conversion pipeline.
		_ = conv
	})

	t.Run("shredded variant with fewer typed_value columns", func(t *testing.T) {
		from := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.Group{
				"name": parquet.String(),
				"age":  parquet.Leaf(parquet.Int32Type),
			}),
		})
		to := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.String()),
		})

		conv, err := parquet.Convert(to, from)
		if err != nil {
			t.Fatal(err)
		}

		_ = conv
	})

	t.Run("shredded to unshredded variant", func(t *testing.T) {
		from := parquet.NewSchema("test", parquet.Group{
			"data": shreddedVariant(parquet.String()),
		})
		to := parquet.NewSchema("test", parquet.Group{
			"data": parquet.Variant(),
		})

		conv, err := parquet.Convert(to, from)
		if err != nil {
			t.Fatal(err)
		}

		// Target columns:
		//   0: metadata (required ByteArray) — maps from source 0
		//   1: value (required ByteArray) — maps from source 2 (value was optional in source)
		if got := conv.Column(0); got != 0 {
			t.Errorf("metadata column mapping: got %d, want 0", got)
		}
		// Source typed_value columns are dropped (not in target).
		// Source value column (optional) maps to target value (required).
		if got := conv.Column(1); got < 0 {
			t.Errorf("value column mapping: got %d, want >= 0 (should map from source value)", got)
		}
	})
}

// TestConvertOutOfBoundsLevelsGuard asserts that a Conversion produced by
// parquet.Convert does not panic when a source row carries repetition or
// definition levels that exceed the lookup-table size, and instead surfaces
// those values as typed nulls at the target column. Such out-of-range levels
// can be synthesized inside the reader pipeline (mask / sibling-fallback)
// when source and target schemas disagree on optionality or nesting depth.
func TestConvertOutOfBoundsLevelsGuard(t *testing.T) {
	type Source struct {
		X int64 `parquet:"x"`
	}
	type Target struct {
		X *int64 `parquet:"x,optional"`
	}

	from := parquet.SchemaOf(Source{})
	to := parquet.SchemaOf(Target{})

	// Required source → optional target makes the definition-level lookup
	// table non-identity (definitionLevels = [1]), which is what causes
	// Convert to install convertToLevels in the pipeline.
	conv, err := parquet.Convert(to, from)
	if err != nil {
		t.Fatal(err)
	}

	// Source max rep=0, max def=0 → lookup tables have length 1. Any
	// rep/def >= 1 in a source value is out of bounds for the tables.
	inBounds := parquet.Int64Value(42).Level(0, 0, 0)
	oobDef := parquet.Int64Value(99).Level(0, 5, 0)
	oobRep := parquet.Int64Value(100).Level(5, 0, 0)

	rows := []parquet.Row{
		{inBounds},
		{oobDef},
		{oobRep},
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("Convert panicked on OOB source levels (expected guard to null the value): %v", r)
		}
	}()

	n, err := conv.Convert(rows)
	if err != nil {
		t.Fatalf("Convert returned error: %v", err)
	}
	if n != len(rows) {
		t.Fatalf("expected %d rows converted, got %d", len(rows), n)
	}

	// In-bounds value: payload preserved, def-level remapped via lookup
	// table from source max (0) to target max (1).
	if len(rows[0]) != 1 {
		t.Fatalf("row 0: expected 1 value, got %d", len(rows[0]))
	}
	got0 := rows[0][0]
	if got0.IsNull() {
		t.Errorf("in-bounds value unexpectedly null: %+v", got0)
	}
	if got0.Kind() != parquet.Int64 || got0.Int64() != 42 {
		t.Errorf("in-bounds value payload mutated: kind=%v int64=%d", got0.Kind(), got0.Int64())
	}
	if got0.RepetitionLevel() != 0 || got0.DefinitionLevel() != 1 {
		t.Errorf("in-bounds levels not remapped correctly: rep=%d def=%d (want rep=0 def=1)",
			got0.RepetitionLevel(), got0.DefinitionLevel())
	}

	// OOB definition level: convertToLevels zeroes the Value, then Convert's
	// post-loop fixup keeps it null (target is optional) and rewrites
	// columnIndex to the target column.
	if len(rows[1]) != 1 {
		t.Fatalf("row 1: expected 1 value, got %d", len(rows[1]))
	}
	got1 := rows[1][0]
	if !got1.IsNull() {
		t.Errorf("oob-definition value: expected typed null, got kind=%v int64=%d",
			got1.Kind(), got1.Int64())
	}
	if got1.RepetitionLevel() != 0 || got1.DefinitionLevel() != 0 {
		t.Errorf("oob-definition value levels not reset: rep=%d def=%d",
			got1.RepetitionLevel(), got1.DefinitionLevel())
	}

	// OOB repetition level: same outcome — typed null at the target column.
	if len(rows[2]) != 1 {
		t.Fatalf("row 2: expected 1 value, got %d", len(rows[2]))
	}
	got2 := rows[2][0]
	if !got2.IsNull() {
		t.Errorf("oob-repetition value: expected typed null, got kind=%v int64=%d",
			got2.Kind(), got2.Int64())
	}
	if got2.RepetitionLevel() != 0 || got2.DefinitionLevel() != 0 {
		t.Errorf("oob-repetition value levels not reset: rep=%d def=%d",
			got2.RepetitionLevel(), got2.DefinitionLevel())
	}

	// End-to-end sanity: the converted rows reconstruct cleanly into the
	// target Go type, with the OOB rows surfacing as nil pointers.
	var present Target
	if err := to.Reconstruct(&present, rows[0]); err != nil {
		t.Fatalf("reconstruct in-bounds row: %v", err)
	}
	if present.X == nil || *present.X != 42 {
		t.Errorf("reconstructed in-bounds X: want &42, got %v", present.X)
	}

	for i, row := range rows[1:] {
		var v Target
		if err := to.Reconstruct(&v, row); err != nil {
			t.Fatalf("reconstruct oob row %d: %v", i+1, err)
		}
		if v.X != nil {
			t.Errorf("reconstructed oob row %d: want X=nil, got %v", i+1, *v.X)
		}
	}
}

func TestConvertStringToNanosecondTime(t *testing.T) {
	type stringRow struct {
		Time string `parquet:"time"`
	}
	type timeRow struct {
		Time int64 `parquet:"time,time(nanosecond)"`
	}
	var data bytes.Buffer
	writer := parquet.NewGenericWriter[stringRow](&data)
	if _, err := writer.Write([]stringRow{
		{"00:00:00"},
		{"12:34:56.789012345"},
		{"23:59:59.999999999"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := parquet.Read[timeRow](bytes.NewReader(data.Bytes()), int64(data.Len()))
	if err != nil {
		t.Fatal(err)
	}
	want := []timeRow{{0}, {45296789012345}, {86399999999999}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("converted rows mismatch: got %#v, want %#v", got, want)
	}
}
