package parquet

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/big"
	"sort"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/format"
	"google.golang.org/protobuf/types/known/structpb"
)

// putBigEndianInt64 writes n as a big-endian two's-complement integer,
// sign-extending into dst when dst is wider than 8 bytes.
func putBigEndianInt64(dst []byte, n int64) {
	if len(dst) < 8 {
		panic("dst shorter than 8 bytes")
	}
	pad := byte(0)
	if n < 0 {
		pad = 0xFF
	}
	for i := range len(dst) - 8 {
		dst[i] = pad
	}
	binary.BigEndian.PutUint64(dst[len(dst)-8:], uint64(n))
}

func TestFixedLenDecimalReadIntoInt64(t *testing.T) {
	type encodedAmount struct {
		Amount [8]byte `parquet:"amount,decimal(2:18)"`
	}
	type integerAmount struct {
		Amount int64 `parquet:"amount,decimal(2:18)"`
	}
	tests := []struct {
		name  string
		cents int64
	}{
		{name: "positive", cents: 100000},
		{name: "negative", cents: -100000},
		{name: "zero", cents: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var encoded [8]byte
			binary.BigEndian.PutUint64(encoded[:], uint64(tt.cents))

			var file bytes.Buffer
			writer := NewGenericWriter[encodedAmount](&file)
			if _, err := writer.Write([]encodedAmount{{Amount: encoded}}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}

			byteReader := NewReader(bytes.NewReader(file.Bytes()))
			var raw encodedAmount
			if err := byteReader.Read(&raw); err != nil {
				t.Fatal(err)
			}
			if err := byteReader.Close(); err != nil {
				t.Fatal(err)
			}
			if raw.Amount != encoded {
				t.Fatalf("stored bytes = %x, want %x", raw.Amount, encoded)
			}

			integerReader := NewReader(bytes.NewReader(file.Bytes()))
			var got integerAmount
			if err := integerReader.Read(&got); err != nil {
				t.Fatal(err)
			}
			if err := integerReader.Close(); err != nil {
				t.Fatal(err)
			}
			if got.Amount != tt.cents {
				t.Fatalf("unscaled amount = %d, want %d (stored bytes %x)", got.Amount, tt.cents, encoded)
			}
		})
	}

	// Precision above 18 is stored as FIXED_LEN_BYTE_ARRAY(16). Values that
	// still fit in int64 are sign-extended across the extra bytes.
	t.Run("16-byte", func(t *testing.T) {
		type encodedAmount struct {
			Amount [16]byte `parquet:"amount,decimal(0:38)"`
		}
		type integerAmount struct {
			Amount int64 `parquet:"amount,decimal(0:18)"`
		}
		tests := []struct {
			name  string
			cents int64
		}{
			{name: "positive", cents: 100000},
			{name: "negative", cents: -100000},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var encoded encodedAmount
				putBigEndianInt64(encoded.Amount[:], tt.cents)

				var file bytes.Buffer
				writer := NewGenericWriter[encodedAmount](&file)
				if _, err := writer.Write([]encodedAmount{encoded}); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}

				integerReader := NewReader(bytes.NewReader(file.Bytes()))
				var got integerAmount
				if err := integerReader.Read(&got); err != nil {
					t.Fatal(err)
				}
				if err := integerReader.Close(); err != nil {
					t.Fatal(err)
				}
				if got.Amount != tt.cents {
					t.Fatalf("unscaled amount = %d, want %d (stored bytes %x)", got.Amount, tt.cents, encoded.Amount)
				}
			})
		}
	})

	// A one-byte FIXED_LEN_BYTE_ARRAY is sign-extended: 0x80 is -128 and 0x7f is 127.
	t.Run("1-byte", func(t *testing.T) {
		type encodedAmount struct {
			Amount [1]byte `parquet:"amount,decimal(0:2)"`
		}
		type int64Amount struct {
			Amount int64 `parquet:"amount,decimal(0:18)"`
		}
		type int32Amount struct {
			Amount int32 `parquet:"amount,decimal(0:9)"`
		}
		tests := []struct {
			name string
			raw  byte
			want int64
		}{
			{name: "negative", raw: 0x80, want: -128},
			{name: "positive", raw: 0x7f, want: 127},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var file bytes.Buffer
				writer := NewGenericWriter[encodedAmount](&file)
				if _, err := writer.Write([]encodedAmount{{Amount: [1]byte{tt.raw}}}); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}

				int64Reader := NewReader(bytes.NewReader(file.Bytes()))
				var got64 int64Amount
				if err := int64Reader.Read(&got64); err != nil {
					t.Fatal(err)
				}
				if err := int64Reader.Close(); err != nil {
					t.Fatal(err)
				}
				if got64.Amount != tt.want {
					t.Fatalf("int64 amount = %d, want %d", got64.Amount, tt.want)
				}

				int32Reader := NewReader(bytes.NewReader(file.Bytes()))
				var got32 int32Amount
				if err := int32Reader.Read(&got32); err != nil {
					t.Fatal(err)
				}
				if err := int32Reader.Close(); err != nil {
					t.Fatal(err)
				}
				if int64(got32.Amount) != tt.want {
					t.Fatalf("int32 amount = %d, want %d", got32.Amount, tt.want)
				}
			})
		}
	})

	t.Run("int32", func(t *testing.T) {
		type encodedAmount struct {
			Amount [8]byte `parquet:"amount,decimal(0:18)"`
		}
		type int32Amount struct {
			Amount int32 `parquet:"amount,decimal(0:9)"`
		}
		write := func(t *testing.T, n int64) *bytes.Reader {
			t.Helper()
			var encoded encodedAmount
			putBigEndianInt64(encoded.Amount[:], n)
			var file bytes.Buffer
			writer := NewGenericWriter[encodedAmount](&file)
			if _, err := writer.Write([]encodedAmount{encoded}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			return bytes.NewReader(file.Bytes())
		}
		for _, n := range []int64{100000, -100000} {
			t.Run(fmt.Sprintf("fits/%d", n), func(t *testing.T) {
				reader := NewReader(write(t, n))
				defer reader.Close()
				var got int32Amount
				if err := reader.Read(&got); err != nil {
					t.Fatal(err)
				}
				if int64(got.Amount) != n {
					t.Fatalf("amount = %d, want %d", got.Amount, n)
				}
			})
		}
		for _, n := range []int64{int64(math.MaxInt32) + 1, int64(math.MinInt32) - 1} {
			t.Run(fmt.Sprintf("overflow/%d", n), func(t *testing.T) {
				reader := NewReader(write(t, n))
				defer reader.Close()
				var got int32Amount
				err := reader.Read(&got)
				if err == nil {
					t.Fatalf("read amount %d, want an error that the value does not fit in int32", got.Amount)
				}
				if !strings.Contains(err.Error(), "does not fit in int32") {
					t.Fatalf("read error = %v, want an int32 overflow", err)
				}
			})
		}
	})

	t.Run("null", func(t *testing.T) {
		type encodedAmount struct {
			Amount *[16]byte `parquet:"amount,decimal(0:38)"`
		}
		type integerAmount struct {
			Amount *int64 `parquet:"amount,decimal(0:18)"`
		}
		const present int64 = -100000
		var raw [16]byte
		putBigEndianInt64(raw[:], present)

		var file bytes.Buffer
		writer := NewGenericWriter[encodedAmount](&file)
		if _, err := writer.Write([]encodedAmount{{}, {Amount: &raw}}); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}

		reader := NewReader(bytes.NewReader(file.Bytes()))
		defer reader.Close()

		var got integerAmount
		if err := reader.Read(&got); err != nil {
			t.Fatal(err)
		}
		if got.Amount != nil {
			t.Fatalf("amount = %d, want null", *got.Amount)
		}
		if err := reader.Read(&got); err != nil {
			t.Fatal(err)
		}
		if got.Amount == nil || *got.Amount != present {
			t.Fatalf("amount = %v, want %d", got.Amount, present)
		}
	})
}

// TestFixedLenDecimalWriteInt64 checks that an int64 written into a
// FIXED_LEN_BYTE_ARRAY(16) decimal is big-endian two's complement. A negative
// value has to be sign-extended: the bytes above the low 8 are 0xFF.
func TestFixedLenDecimalWriteInt64(t *testing.T) {
	schema := NewSchema("row", Group{
		"amount": Decimal(0, 38, FixedLenByteArrayType(16)),
	})
	type intAmount struct {
		Amount int64 `parquet:"amount"`
	}
	type rawAmount struct {
		Amount [16]byte `parquet:"amount,decimal(0:38)"`
	}
	tests := []struct {
		name  string
		cents int64
	}{
		{name: "positive", cents: 100000},
		{name: "negative", cents: -100000},
		{name: "min", cents: math.MinInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var file bytes.Buffer
			writer := NewGenericWriter[intAmount](&file, schema)
			if _, err := writer.Write([]intAmount{{Amount: tt.cents}}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}

			reader := NewReader(bytes.NewReader(file.Bytes()))
			defer reader.Close()
			var got rawAmount
			if err := reader.Read(&got); err != nil {
				t.Fatal(err)
			}
			var want [16]byte
			putBigEndianInt64(want[:], tt.cents)
			if got.Amount != want {
				t.Fatalf("stored bytes = %x, want %x", got.Amount, want)
			}
		})
	}
}

func TestInt64FromDecimalBytes(t *testing.T) {
	cases := []struct {
		raw  []byte
		want int64
	}{
		{[]byte{0x80}, -128},
		{[]byte{0x7f}, 127},
		{[]byte{0x01, 0x00}, 256},
		{[]byte{0xff}, -1},
	}
	for _, tt := range cases {
		got, err := int64FromDecimalBytes(tt.raw)
		if err != nil {
			t.Fatalf("%x: %v", tt.raw, err)
		}
		if got != tt.want {
			t.Fatalf("%x = %d, want %d", tt.raw, got, tt.want)
		}
	}
	_, err := int64FromDecimalBytes(bytes.Repeat([]byte{0x01}, 9))
	if err == nil {
		t.Fatal("expected a value wider than int64 to be rejected")
	}
}

func TestDecimalInt64PanicMessage(t *testing.T) {
	for _, precision := range []int{0, 19} {
		t.Run(fmt.Sprintf("precision=%d", precision), func(t *testing.T) {
			var p any
			func() {
				defer func() { p = recover() }()
				Decimal(0, precision, Int64Type)
			}()
			want := "DECIMAL annotated with Int64 must have precision >= 1 and <= 18, got " + fmt.Sprintf("%d", precision)
			if p == nil {
				t.Fatal("expected Decimal() to panic for out-of-range Int64 precision")
			}
			if got := fmt.Sprintf("%s", p); got != want {
				t.Errorf("wrong panic message:\n got: %s\nwant: %s", got, want)
			}
		})
	}
}

func TestCompareDecimalByteArrays(t *testing.T) {
	tests := []struct {
		a, b []byte
		want int
	}{
		// equal lengths
		{[]byte{0x00, 0x01}, []byte{0x00, 0x01}, 0},  // +1 == +1
		{[]byte{0xFF, 0xFF}, []byte{0x00, 0x01}, -1}, // -1 < +1
		{[]byte{0x00, 0x01}, []byte{0xFF, 0xFF}, +1}, // +1 > -1
		{[]byte{0xFF, 0xFF}, []byte{0xFF, 0x00}, +1}, // -1 > -256
		{[]byte{0x80, 0x00}, []byte{0xFF, 0xFF}, -1}, // -32768 < -1
		{[]byte{0x00, 0x01}, []byte{0x7F, 0xFF}, -1}, // +1 < +32767
		{[]byte{0x00, 0x00}, []byte{0xFF, 0xFF}, +1}, // 0 > -1
		{[]byte{0x00, 0x00}, []byte{0x00, 0x01}, -1}, // 0 < +1
		// different lengths (BYTE_ARRAY backed decimals)
		{[]byte{0x01}, []byte{0x00, 0x01}, 0},  // +1 == +1
		{[]byte{0xFF}, []byte{0xFF, 0xFF}, 0},  // -1 == -1
		{[]byte{0xFF}, []byte{0xFF, 0x00}, +1}, // -1 > -256
		{[]byte{0x01}, []byte{0x01, 0x00}, -1}, // +1 < +256
		{[]byte{0xFF}, []byte{0x01}, -1},       // -1 < +1
		{[]byte{0x00, 0x80}, []byte{0x7F}, +1}, // +128 > +127
		{[]byte{0xFF, 0x80}, []byte{0x80}, 0},  // -128 == -128
		{nil, nil, 0},                          // 0 == 0
		{nil, []byte{0x01}, -1},                // 0 < +1
		{nil, []byte{0xFF}, +1},                // 0 > -1
	}

	sign := func(k int) int {
		switch {
		case k < 0:
			return -1
		case k > 0:
			return +1
		default:
			return 0
		}
	}

	for _, tt := range tests {
		if got := sign(compareDecimalByteArrays(tt.a, tt.b)); got != tt.want {
			t.Errorf("compareDecimalByteArrays(%X, %X) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
		if got := sign(compareDecimalByteArrays(tt.b, tt.a)); got != -tt.want {
			t.Errorf("compareDecimalByteArrays(%X, %X) = %d, want %d", tt.b, tt.a, got, -tt.want)
		}
	}
}

// TestDecimalStatistics verifies that decimals backed by BYTE_ARRAY and
// FIXED_LEN_BYTE_ARRAY write column chunk statistics and column index bounds
// using the signed sort order defined by the parquet format, instead of the
// unsigned byte order of the physical type under which every negative value
// sorts above every positive value.
//
// https://github.com/parquet-go/parquet-go/issues/592
func TestDecimalStatistics(t *testing.T) {
	tests := []struct {
		name    string
		node    Node
		values  [][]byte
		wantMin []byte
		wantMax []byte
	}{
		{
			name: "fixed length byte array",
			node: Decimal(0, 4, FixedLenByteArrayType(2)),
			values: [][]byte{
				{0x00, 0x01}, // +1
				{0xFF, 0xFF}, // -1
				{0x01, 0x00}, // +256
				{0xFF, 0x00}, // -256
			},
			wantMin: []byte{0xFF, 0x00},
			wantMax: []byte{0x01, 0x00},
		},
		{
			name: "fixed length byte array dictionary",
			node: Encoded(Decimal(0, 4, FixedLenByteArrayType(2)), &RLEDictionary),
			values: [][]byte{
				{0x00, 0x01}, // +1
				{0xFF, 0xFF}, // -1
				{0x01, 0x00}, // +256
				{0xFF, 0x00}, // -256
			},
			wantMin: []byte{0xFF, 0x00},
			wantMax: []byte{0x01, 0x00},
		},
		{
			name: "fixed length byte array 16",
			node: Decimal(0, 38, FixedLenByteArrayType(16)),
			values: [][]byte{
				{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01}, // +1
				{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, // -1
			},
			wantMin: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF},
			wantMax: []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01},
		},
		{
			name: "byte array",
			node: Decimal(0, 18, ByteArrayType),
			values: [][]byte{
				{0x01},       // +1
				{0xFF},       // -1
				{0x01, 0x00}, // +256
				{0xFF, 0x00}, // -256
			},
			wantMin: []byte{0xFF, 0x00},
			wantMax: []byte{0x01, 0x00},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := NewSchema("t", Group{"d": Optional(tt.node)})

			buf := new(bytes.Buffer)
			writer := NewGenericWriter[any](buf, schema)
			for _, v := range tt.values {
				if _, err := writer.Write([]any{map[string]any{"d": v}}); err != nil {
					t.Fatalf("failed to write: %v", err)
				}
			}
			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			if err != nil {
				t.Fatalf("failed to open file: %v", err)
			}

			stats := f.Metadata().RowGroups[0].Columns[0].MetaData.Statistics
			if !bytes.Equal(stats.MinValue, tt.wantMin) {
				t.Errorf("column chunk statistics min = %X, want %X", stats.MinValue, tt.wantMin)
			}
			if !bytes.Equal(stats.MaxValue, tt.wantMax) {
				t.Errorf("column chunk statistics max = %X, want %X", stats.MaxValue, tt.wantMax)
			}

			columnIndexes := f.ColumnIndexes()
			if len(columnIndexes) != 1 {
				t.Fatalf("expected 1 column index, got %d", len(columnIndexes))
			}
			if got := columnIndexes[0].MinValues[0]; !bytes.Equal(got, tt.wantMin) {
				t.Errorf("column index min = %X, want %X", got, tt.wantMin)
			}
			if got := columnIndexes[0].MaxValues[0]; !bytes.Equal(got, tt.wantMax) {
				t.Errorf("column index max = %X, want %X", got, tt.wantMax)
			}
		})
	}
}

// TestDecimalColumnIndexBoundaryOrder verifies that the boundary order of the
// column index of binary decimal columns is determined with the signed sort
// order: the pages below are descending under the signed order but would be
// (incorrectly) ascending under the unsigned byte order.
func TestDecimalColumnIndexBoundaryOrder(t *testing.T) {
	typ := Decimal(0, 4, FixedLenByteArrayType(2)).Type()
	indexer := typ.NewColumnIndexer(0)

	// page 1: [+1, +2], page 2: [-5, -3]
	indexer.IndexPage(2, 0,
		makeValueBytes(FixedLenByteArray, []byte{0x00, 0x01}),
		makeValueBytes(FixedLenByteArray, []byte{0x00, 0x02}),
	)
	indexer.IndexPage(2, 0,
		makeValueBytes(FixedLenByteArray, []byte{0xFF, 0xFB}),
		makeValueBytes(FixedLenByteArray, []byte{0xFF, 0xFD}),
	)

	columnIndex := indexer.ColumnIndex()
	if columnIndex.BoundaryOrder != format.Descending {
		t.Errorf("boundary order = %s, want %s", columnIndex.BoundaryOrder, format.Descending)
	}
}

// TestDecimalSortingOrder verifies that sorting rows by a binary decimal
// column applies the signed sort order.
func TestDecimalSortingOrder(t *testing.T) {
	schema := NewSchema("t", Group{"d": Decimal(0, 4, FixedLenByteArrayType(2))})
	buffer := NewGenericBuffer[any](schema,
		SortingRowGroupConfig(SortingColumns(Ascending("d"))),
	)

	values := [][]byte{
		{0x00, 0x01}, // +1
		{0xFF, 0x00}, // -256
		{0x01, 0x00}, // +256
		{0xFF, 0xFF}, // -1
	}
	for _, v := range values {
		if _, err := buffer.Write([]any{map[string]any{"d": v}}); err != nil {
			t.Fatalf("failed to write: %v", err)
		}
	}
	sort.Sort(buffer)

	rows := make([]Row, len(values))
	reader := buffer.Rows()
	defer reader.Close()
	if n, err := reader.ReadRows(rows); n != len(values) {
		t.Fatalf("expected to read %d rows, got %d (%v)", len(values), n, err)
	}

	want := [][]byte{
		{0xFF, 0x00}, // -256
		{0xFF, 0xFF}, // -1
		{0x00, 0x01}, // +1
		{0x01, 0x00}, // +256
	}
	for i, row := range rows {
		if got := row[0].ByteArray(); !bytes.Equal(got, want[i]) {
			t.Errorf("row %d = %X, want %X", i, got, want[i])
		}
	}
}

func TestFixedLenDecimalWriteFloat(t *testing.T) {
	for _, size := range []int{4, 8, 16} {
		for _, scale := range []int{0, 2} {
			for _, optional := range []bool{false, true} {
				for _, input := range []string{"float32", "float64", "interface", "structpb"} {
					t.Run(fmt.Sprintf("size=%d/scale=%d/optional=%t/%s", size, scale, optional, input), func(t *testing.T) {
						precision := map[int]int{4: 9, 8: 18, 16: 38}[size]
						node := Decimal(scale, precision, FixedLenByteArrayType(size))
						if optional {
							node = Optional(node)
						}
						schema := NewSchema("row", Group{"amount": node})
						type testCase struct {
							value float64
							want  [2]string
						}
						tests := []testCase{
							{1.25, [2]string{"1", "1.25"}}, {-1.25, [2]string{"-1", "-1.25"}},
							{0, [2]string{"0", "0.00"}},
							{1.125, [2]string{"1", "1.13"}}, {-1.125, [2]string{"-1", "-1.13"}},
							{128, [2]string{"128", "128.00"}}, {-128, [2]string{"-128", "-128.00"}},
						}
						if size == 16 {
							tests = append(tests,
								testCase{0x1p64, [2]string{"18446744073709551616", "18446744073709551616.00"}},
								testCase{-0x1p64, [2]string{"-18446744073709551616", "-18446744073709551616.00"}})
							if input != "float32" {
								tests = append(tests, testCase{0x1.859cde9cc4762p+74, [2]string{"28748348356621485735936", "28748348356621485735936.00"}})
							}
						}
						var rows []any
						var want []string
						for _, tt := range tests {
							var value any = tt.value
							if input == "float32" {
								value = float32(tt.value)
							}
							if optional && tt.value == 0 {
								if input == "float32" {
									value = new(float32(0))
								} else {
									value = new(float64(0))
								}
							}
							var row any = map[string]any{"amount": value}
							switch input {
							case "interface":
								row = struct {
									Amount any `parquet:"amount"`
								}{value}
							case "structpb":
								row = &structpb.Struct{Fields: map[string]*structpb.Value{"amount": structpb.NewNumberValue(tt.value)}}
							}
							rows = append(rows, row)
							want = append(want, tt.want[scale/2])
							if optional {
								var null any = map[string]any{"amount": nil}
								switch input {
								case "interface":
									null = struct {
										Amount any `parquet:"amount"`
									}{}
								case "structpb":
									null = &structpb.Struct{Fields: map[string]*structpb.Value{"amount": structpb.NewNullValue()}}
								}
								rows = append(rows, null)
								want = append(want, "null")
							}
						}
						var buf bytes.Buffer
						w := NewGenericWriter[any](&buf, schema)
						if n, err := w.Write(rows); n != len(rows) || err != nil {
							t.Fatalf("write rows: n=%d err=%v", n, err)
						}
						if err := w.Close(); err != nil {
							t.Fatalf("close writer: %v", err)
						}
						f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
						if err != nil {
							t.Fatal(err)
						}
						if f.NumRows() != int64(len(rows)) {
							t.Fatalf("row count: got %d, want %d", f.NumRows(), len(rows))
						}
						for _, rg := range f.RowGroups() {
							if n := rg.ColumnChunks()[0].NumValues(); n != rg.NumRows() {
								t.Fatalf("column value count: got %d, want %d", n, rg.NumRows())
							}
						}
						r := NewGenericReader[any](f)
						defer r.Close()
						got := make([]any, len(rows))
						if n, err := r.Read(got); n != len(rows) || (err != nil && err != io.EOF) {
							t.Fatalf("read rows: n=%d err=%v", n, err)
						}
						for i, row := range got {
							value := row.(map[string]any)["amount"]
							text := "null"
							if value != nil {
								text = value.(*big.Float).Text('f', scale)
							}
							if text != want[i] {
								t.Errorf("row %d: got %s, want %s", i, text, want[i])
							}
						}
					})
				}
			}
		}
	}
}

func TestBigFloatDecimalWrite(t *testing.T) {
	const floatPrecision = 256
	belowHalf := fmt.Sprintf("0x%sp-%d", strings.Repeat("f", floatPrecision/4), floatPrecision+1)
	belowCentHalf := new(big.Float).SetPrec(floatPrecision).SetMode(big.ToZero).SetRat(big.NewRat(1, 200)).Text('p', 0)
	for _, physical := range []struct {
		typ       Type
		precision int
		limit     int64
	}{
		{Int32Type, 9, 1000000000}, {Int32Type, 3, 1000},
		{Int64Type, 18, 1000000000000000000}, {Int64Type, 3, 1000},
	} {
		for _, form := range []string{"map", "struct"} {
			for _, tt := range []struct {
				value  string
				scale  int
				want   int64
				mode   string
				reject bool
			}{
				// Binary 48 and 57 are ASCII '0' and '9', not decimal text.
				{"48", 0, 48, "", false}, {"57", 0, 57, "", false},
				{"0.48", 2, 48, "", false}, {"0", 0, 0, "", false},
				{"-1.125", 2, -113, "", false},
				{"0.5", 0, 1, "", false}, {"-0.5", 0, -1, "", false},
				{belowHalf, 0, 0, "", false}, {"-" + belowHalf, 0, 0, "", false},
				{belowCentHalf, 2, 0, "", false}, {"-" + belowCentHalf, 2, 0, "", false},
				{fmt.Sprint(physical.limit - 1), 0, physical.limit - 1, "", false},
				{fmt.Sprint(1 - physical.limit), 0, 1 - physical.limit, "", false},
				{fmt.Sprint(physical.limit), 0, 0, "", true},
				{fmt.Sprint(-physical.limit), 0, 0, "", true},
				{"18446744073709551616", 0, 0, "", true},
				{"-18446744073709551616", 0, 0, "", true},
				{fmt.Sprintf("%d.5", physical.limit-1), 0, 0, "", true},
				{fmt.Sprintf("-%d.5", physical.limit-1), 0, 0, "", true},
				{"0.48", 2, 48, "dictionary", false},
				{"0", 2, 0, "optional", false}, {"", 2, 0, "optional", false},
				{belowHalf, 0, 1, "fixed", false}, // Binary decimals retain their existing rounding.
				{"Inf", 0, 0, "nonfinite", true}, {"-Inf", 0, 0, "nonfinite", true},
			} {
				t.Run(fmt.Sprintf("%s/precision=%d/%s/%s/scale=%d/%s", physical.typ, physical.precision, form, tt.value, tt.scale, tt.mode), func(t *testing.T) {
					node := Decimal(tt.scale, physical.precision, physical.typ)
					want := Int64Value(tt.want)
					if physical.typ.Kind() == Int32 {
						want = Int32Value(int32(tt.want))
					}
					if tt.mode == "fixed" {
						node = Decimal(tt.scale, physical.precision, FixedLenByteArrayType(8))
						want = FixedLenByteArrayValue(fixedBytesFromInt64(8, tt.want))
					}
					if tt.mode == "dictionary" {
						node = Encoded(node, &RLEDictionary)
					}
					if tt.mode == "optional" {
						node, want = Optional(node), want.Level(0, 1, 0)
					}
					var f *big.Float
					if tt.value != "" {
						var err error
						f, _, err = big.ParseFloat(tt.value, 0, floatPrecision, big.ToNearestEven)
						if err != nil {
							t.Fatal(err)
						}
					} else {
						want = NullValue()
					}
					var row any = map[string]any{"amount": f}
					if form == "struct" {
						row = struct {
							Amount *big.Float `parquet:"amount"`
						}{f}
					}
					var buf bytes.Buffer
					w := NewGenericWriter[any](&buf, NewSchema("row", Group{"amount": node}))
					var p any
					func() {
						defer func() { p = recover() }()
						if _, err := w.Write([]any{row}); err != nil {
							t.Fatal(err)
						}
					}()
					if tt.reject {
						wantPanic := "writeBigFloat: decimal value exceeds precision"
						if tt.mode == "nonfinite" {
							wantPanic = "writeBigFloat: non-finite decimal value"
						}
						if p == nil || fmt.Sprint(p) != wantPanic {
							t.Fatalf("decimal rejection: got panic %v, want %q", p, wantPanic)
						}
						return
					}
					if p != nil {
						t.Fatalf("decimal write panicked: %v", p)
					}
					if err := w.Close(); err != nil {
						t.Fatal(err)
					}
					if got := readRawRows(t, &buf, 1); len(got) != 1 || !got[0].Equal(Row{want.Level(0, want.DefinitionLevel(), 0)}) {
						t.Fatalf("stored rows: got %v, want %v", got, want)
					}
				})
			}
		}
	}
}

func convertDecimal(t *testing.T, from, to Node, v Value) (string, error) {
	t.Helper()
	conv, err := Convert(
		NewSchema("s", Group{"a": to}),
		NewSchema("s", Group{"a": from}),
	)
	if err != nil {
		t.Fatal(err)
	}
	rows := []Row{{v.Level(1, 2, 3)}}
	_, err = conv.Convert(rows)
	if err != nil {
		return "", err
	}
	got := rows[0][0]
	// Convert rewrites the column index to the target column. Repetition and
	// definition levels stay on the value.
	if got.RepetitionLevel() != 1 || got.DefinitionLevel() != 2 || got.Column() != 0 {
		t.Errorf("levels = (%d,%d,%d), want (1,2,0)", got.RepetitionLevel(), got.DefinitionLevel(), got.Column())
	}
	return hex.EncodeToString(got.ByteArray()), nil
}

func TestDecimalToBinary(t *testing.T) {
	flba := FixedLenByteArrayType
	cases := []struct {
		name     string
		from, to Node
		in       Value
		want     string
	}{
		{"INT32 -12345 -> FLBA(16)", Decimal(2, 9, Int32Type), Decimal(2, 30, flba(16)),
			ValueOf(int32(-12345)), "ffffffffffffffffffffffffffffcfc7"},
		{"INT64 12345 -> BYTE_ARRAY", Decimal(2, 18, Int64Type), Decimal(2, 30, ByteArrayType),
			ValueOf(int64(12345)), "3039"},
		{"FLBA(4) -12345 -> FLBA(8)", Decimal(2, 9, flba(4)), Decimal(2, 18, flba(8)),
			FixedLenByteArrayValue([]byte{0xff, 0xff, 0xcf, 0xc7}), "ffffffffffffcfc7"},
		{"FLBA(8) 12345 -> FLBA(4)", Decimal(2, 18, flba(8)), Decimal(2, 9, flba(4)),
			FixedLenByteArrayValue([]byte{0, 0, 0, 0, 0, 0, 0x30, 0x39}), "00003039"},
		{"INT32 -12345 -> BYTE_ARRAY", Decimal(2, 9, Int32Type), Decimal(2, 30, ByteArrayType),
			ValueOf(int32(-12345)), "cfc7"},
		{"INT32 128 -> BYTE_ARRAY", Decimal(0, 9, Int32Type), Decimal(0, 30, ByteArrayType),
			ValueOf(int32(128)), "0080"},
		{"INT32 -128 -> FLBA(1)", Decimal(0, 9, Int32Type), Decimal(0, 2, flba(1)),
			ValueOf(int32(-128)), "80"},
		{"INT64 0 -> BYTE_ARRAY", Decimal(0, 18, Int64Type), Decimal(0, 10, ByteArrayType),
			ValueOf(int64(0)), "00"},
		{"INT64 min -> FLBA(16)", Decimal(0, 18, Int64Type), Decimal(0, 38, flba(16)),
			ValueOf(int64(math.MinInt64)), "ffffffffffffffff8000000000000000"},
		{"BYTE_ARRAY -255 -> FLBA(4)", Decimal(0, 10, ByteArrayType), Decimal(0, 9, flba(4)),
			ByteArrayValue([]byte{0xff, 0x01}), "ffffff01"},
		{"FLBA(4) 128 -> BYTE_ARRAY", Decimal(0, 9, flba(4)), Decimal(0, 18, ByteArrayType),
			FixedLenByteArrayValue([]byte{0x00, 0x00, 0x00, 0x80}), "0080"},
		{"FLBA(4) same width", Decimal(0, 9, flba(4)), Decimal(2, 9, flba(4)),
			FixedLenByteArrayValue([]byte{0xff, 0xff, 0xcf, 0xc7}), "ffffcfc7"},
		{"empty BYTE_ARRAY -> FLBA(4)", Decimal(0, 10, ByteArrayType), Decimal(0, 9, flba(4)),
			ByteArrayValue(nil), "00000000"},
		{"empty BYTE_ARRAY -> BYTE_ARRAY", Decimal(0, 10, ByteArrayType), Decimal(0, 18, ByteArrayType),
			ByteArrayValue(nil), ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := convertDecimal(t, c.from, c.to, c.in)
			if err != nil || got != c.want {
				t.Errorf("got %s (err %v), want %s", got, err, c.want)
			}
		})
	}

	overflows := []struct {
		name     string
		from, to Node
		in       Value
	}{
		{"FLBA(8) overflow -> FLBA(4)", Decimal(2, 18, flba(8)), Decimal(2, 9, flba(4)),
			FixedLenByteArrayValue([]byte{0x01, 0, 0, 0, 0, 0, 0x30, 0x39})},
		{"INT32 128 -> FLBA(1)", Decimal(0, 9, Int32Type), Decimal(0, 2, flba(1)),
			ValueOf(int32(128))},
		{"INT32 min -> FLBA(3)", Decimal(0, 9, Int32Type), Decimal(0, 9, flba(3)),
			ValueOf(int32(math.MinInt32))},
		{"BYTE_ARRAY -129 -> FLBA(1)", Decimal(0, 10, ByteArrayType), Decimal(0, 2, flba(1)),
			ByteArrayValue([]byte{0xff, 0x7f})},
	}
	for _, c := range overflows {
		t.Run(c.name, func(t *testing.T) {
			got, err := convertDecimal(t, c.from, c.to, c.in)
			if err == nil {
				t.Fatalf("no error, got %s", got)
			}
			if !strings.Contains(err.Error(), "does not fit") {
				t.Fatalf("error %v, want a fit error", err)
			}
		})
	}
}

func TestDecimalIntMatchesFixedWidthEncoding(t *testing.T) {
	values := []int64{
		0, 1, -1, 127, 128, -128, -129,
		12345, -12345,
		math.MaxInt32, math.MinInt32,
		math.MaxInt64, math.MinInt64,
		1 << 40, -1 << 40,
	}
	asInt64 := Decimal(0, 18, Int64Type).Type()
	asInt32 := Decimal(0, 9, Int32Type).Type()
	flba16 := Decimal(0, 38, FixedLenByteArrayType(16)).Type()
	flba8 := Decimal(0, 18, FixedLenByteArrayType(8)).Type()
	flba4 := Decimal(0, 9, FixedLenByteArrayType(4)).Type()
	asBytes := Decimal(0, 38, ByteArrayType).Type()
	for _, v := range values {
		var want [16]byte
		putBigEndianInt64(want[:], v)
		got, err := flba16.ConvertValue(Int64Value(v), asInt64)
		if err != nil {
			t.Fatalf("%d: %v", v, err)
		}
		if !bytes.Equal(got.ByteArray(), want[:]) {
			t.Fatalf("%d FLBA(16): got %x want %x", v, got.ByteArray(), want)
		}
		got, err = flba8.ConvertValue(Int64Value(v), asInt64)
		if err != nil {
			t.Fatalf("%d FLBA(8): %v", v, err)
		}
		if !bytes.Equal(got.ByteArray(), want[8:]) {
			t.Fatalf("%d FLBA(8): got %x want %x", v, got.ByteArray(), want[8:])
		}
		wide := FixedLenByteArrayValue(append([]byte(nil), want[:]...))
		narrow, err := flba8.ConvertValue(wide, flba16)
		if err != nil {
			t.Fatalf("%d narrow wide: %v", v, err)
		}
		if !bytes.Equal(narrow.ByteArray(), want[8:]) {
			t.Fatalf("%d narrow: got %x want %x", v, narrow.ByteArray(), want[8:])
		}
		minimal := want[decimalTrimStart(want[:]):]
		got, err = asBytes.ConvertValue(Int64Value(v), asInt64)
		if err != nil {
			t.Fatalf("%d BYTE_ARRAY: %v", v, err)
		}
		if !bytes.Equal(got.ByteArray(), minimal) {
			t.Fatalf("%d BYTE_ARRAY: got %x want %x", v, got.ByteArray(), minimal)
		}
		back, err := asInt64.ConvertValue(got, asBytes)
		if err != nil {
			t.Fatalf("%d round trip: %v", v, err)
		}
		if back.Int64() != v {
			t.Fatalf("%d round trip got %d", v, back.Int64())
		}
		if v < math.MinInt32 || v > math.MaxInt32 {
			if _, err := flba4.ConvertValue(Int64Value(v), asInt64); err == nil {
				t.Fatalf("%d fits in FLBA(4)", v)
			}
			continue
		}
		got, err = flba4.ConvertValue(Int32Value(int32(v)), asInt32)
		if err != nil {
			t.Fatalf("%d FLBA(4): %v", v, err)
		}
		if !bytes.Equal(got.ByteArray(), want[12:]) {
			t.Fatalf("%d FLBA(4): got %x want %x", v, got.ByteArray(), want[12:])
		}
		got, err = flba16.ConvertValue(Int32Value(int32(v)), asInt32)
		if err != nil {
			t.Fatalf("%d int32 FLBA(16): %v", v, err)
		}
		if !bytes.Equal(got.ByteArray(), want[:]) {
			t.Fatalf("%d int32 FLBA(16): got %x want %x", v, got.ByteArray(), want)
		}
	}
}

func TestDecimalConvertValuePreservesLevels(t *testing.T) {
	from := Decimal(2, 9, Int32Type).Type()
	to := Decimal(2, 30, FixedLenByteArrayType(16)).Type()
	got, err := to.ConvertValue(Int32Value(-12345).Level(1, 2, 3), from)
	if err != nil {
		t.Fatal(err)
	}
	if got.RepetitionLevel() != 1 || got.DefinitionLevel() != 2 || got.Column() != 3 {
		t.Fatalf("levels = (%d,%d,%d), want (1,2,3)", got.RepetitionLevel(), got.DefinitionLevel(), got.Column())
	}
	if hex.EncodeToString(got.ByteArray()) != "ffffffffffffffffffffffffffffcfc7" {
		t.Fatalf("got %x", got.ByteArray())
	}
	if got.Kind() != FixedLenByteArray {
		t.Fatalf("kind = %s", got.Kind())
	}
}

func TestDecimalFixedLenToInteger(t *testing.T) {
	src := FixedLenByteArrayValue([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xcf, 0xc7}).Level(1, 2, 3)
	from := Decimal(2, 18, FixedLenByteArrayType(8)).Type()
	got, err := Decimal(2, 18, Int64Type).Type().ConvertValue(src, from)
	if err != nil {
		t.Fatal(err)
	}
	if got.Int64() != -12345 || got.Kind() != Int64 {
		t.Fatalf("int64 = %d kind %s", got.Int64(), got.Kind())
	}
	if got.RepetitionLevel() != 1 || got.DefinitionLevel() != 2 || got.Column() != 3 {
		t.Fatalf("levels = (%d,%d,%d), want (1,2,3)", got.RepetitionLevel(), got.DefinitionLevel(), got.Column())
	}
	got, err = Decimal(2, 9, Int32Type).Type().ConvertValue(src, from)
	if err != nil {
		t.Fatal(err)
	}
	if got.Int32() != -12345 || got.Kind() != Int32 {
		t.Fatalf("int32 = %d kind %s", got.Int32(), got.Kind())
	}
	wide := Decimal(0, 38, FixedLenByteArrayType(16)).Type()
	_, err = Decimal(0, 18, Int64Type).Type().ConvertValue(
		FixedLenByteArrayValue(bytes.Repeat([]byte{0x01}, 16)), wide)
	if err == nil {
		t.Fatal("expected a value wider than int64 to be rejected")
	}
}

func TestReadDecimalAsFixedLenByteArray(t *testing.T) {
	type written struct {
		A int32 `parquet:"a,decimal(2:9)"`
	}
	buf := new(bytes.Buffer)
	if err := Write(buf, []written{{A: -12345}}); err != nil {
		t.Fatal(err)
	}
	to := NewSchema("s", Group{"a": Decimal(2, 30, FixedLenByteArrayType(16))})
	r := NewReader(bytes.NewReader(buf.Bytes()), to)
	rows := make([]Row, 1)
	n, err := r.ReadRows(rows)
	if n != 1 {
		t.Fatalf("read rows: n=%d err=%v", n, err)
	}
	if got := hex.EncodeToString(rows[0][0].ByteArray()); got != "ffffffffffffffffffffffffffffcfc7" {
		t.Errorf("read -123.45 as decimal(2,30) FLBA(16): got %s", got)
	}
}

// A source that is not a decimal keeps the physical byte conversion. Decimal
// encoding applies only when the source type is a decimal.
func TestNonDecimalSourceKeepsPhysicalConversion(t *testing.T) {
	cases := []struct {
		name string
		src  Type
		val  Value
		dst  Type
	}{
		{
			name: "INT32 to FLBA",
			src:  Int32Type,
			val:  Int32Value(-12345).Level(1, 2, 3),
			dst:  FixedLenByteArrayType(8),
		},
		{
			name: "BYTE_ARRAY to FLBA",
			src:  ByteArrayType,
			val:  ByteArrayValue([]byte{0xff, 0x01}).Level(1, 2, 3),
			dst:  FixedLenByteArrayType(4),
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			decimal := Decimal(0, 18, c.dst).Type()
			want, err := c.dst.ConvertValue(c.val, c.src)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decimal.ConvertValue(c.val, c.src)
			if err != nil {
				t.Fatal(err)
			}
			if got.Kind() != want.Kind() || !bytes.Equal(got.ByteArray(), want.ByteArray()) {
				t.Fatalf("got %s %x, physical %s %x", got.Kind(), got.ByteArray(), want.Kind(), want.ByteArray())
			}
			if got.RepetitionLevel() != 1 || got.DefinitionLevel() != 2 || got.Column() != 3 {
				t.Fatalf("levels = (%d,%d,%d), want (1,2,3)", got.RepetitionLevel(), got.DefinitionLevel(), got.Column())
			}
		})
	}
}

func TestDecimalAssignBigFloatAndFloats(t *testing.T) {
	t.Run("int32 and int64 into big.Float and float targets", func(t *testing.T) {
		type bigPtrRow struct {
			Amount *big.Float `parquet:"amount"`
		}
		type bigValRow struct {
			Amount big.Float `parquet:"amount"`
		}
		type f64Row struct {
			Amount float64 `parquet:"amount"`
		}
		type f32Row struct {
			Amount float32 `parquet:"amount"`
		}

		cases := []struct {
			name     string
			node     Node
			input    string
			wantText string
			scale    int
			optional bool
		}{
			{
				name:     "required int32",
				node:     Decimal(2, 9, Int32Type),
				input:    "-12345.67",
				wantText: "-12345.67",
				scale:    2,
			},
			{
				name:     "optional int32",
				node:     Optional(Decimal(2, 9, Int32Type)),
				input:    "48.05",
				wantText: "48.05",
				scale:    2,
				optional: true,
			},
			{
				name:     "required int64 high precision",
				node:     Decimal(2, 18, Int64Type),
				input:    "1234567890123456.78",
				wantText: "1234567890123456.78",
				scale:    2,
			},
			{
				name:     "optional int64",
				node:     Optional(Decimal(2, 18, Int64Type)),
				input:    "-98765432101234.56",
				wantText: "-98765432101234.56",
				scale:    2,
				optional: true,
			},
			{
				name:     "optional fixed len byte array",
				node:     Optional(Decimal(2, 18, FixedLenByteArrayType(8))),
				input:    "1234567890123456.78",
				wantText: "1234567890123456.78",
				scale:    2,
				optional: true,
			},
			{
				name:     "optional byte array",
				node:     Optional(Decimal(2, 18, ByteArrayType)),
				input:    "-42.75",
				wantText: "-42.75",
				scale:    2,
				optional: true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				val, _, err := big.ParseFloat(tc.input, 10, 256, big.ToNearestEven)
				if err != nil {
					t.Fatal(err)
				}
				schema := NewSchema("row", Group{"amount": tc.node})
				var buf bytes.Buffer
				w := NewGenericWriter[bigPtrRow](&buf, schema)
				rowsToWrite := []bigPtrRow{{Amount: val}}
				if tc.optional {
					rowsToWrite = append(rowsToWrite, bigPtrRow{Amount: nil})
				}
				if _, err := w.Write(rowsToWrite); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}

				data := buf.Bytes()

				rPtr := NewGenericReader[bigPtrRow](bytes.NewReader(data), schema)
				gotPtr := make([]bigPtrRow, len(rowsToWrite))
				n, err := rPtr.Read(gotPtr)
				rPtr.Close()
				if err != nil && err != io.EOF {
					t.Fatalf("read *big.Float: %v", err)
				}
				if n != len(rowsToWrite) {
					t.Fatalf("read *big.Float: got %d rows, want %d", n, len(rowsToWrite))
				}
				if gotPtr[0].Amount == nil || gotPtr[0].Amount.Text('f', tc.scale) != tc.wantText {
					t.Fatalf("*big.Float got %v, want %s", gotPtr[0].Amount, tc.wantText)
				}
				if tc.optional && gotPtr[1].Amount != nil {
					t.Fatalf("optional null *big.Float got %v, want nil", gotPtr[1].Amount)
				}

				if !tc.optional {
					rVal := NewGenericReader[bigValRow](bytes.NewReader(data), schema)
					gotVal := make([]bigValRow, 1)
					n, err := rVal.Read(gotVal)
					rVal.Close()
					if err != nil && err != io.EOF {
						t.Fatalf("read big.Float: %v", err)
					}
					if n != 1 || gotVal[0].Amount.Text('f', tc.scale) != tc.wantText {
						t.Fatalf("big.Float got %s, want %s", gotVal[0].Amount.Text('f', tc.scale), tc.wantText)
					}

					r64 := NewGenericReader[f64Row](bytes.NewReader(data), schema)
					got64 := make([]f64Row, 1)
					n, err = r64.Read(got64)
					r64.Close()
					if err != nil && err != io.EOF {
						t.Fatalf("read float64: %v", err)
					}
					wantF64, _ := val.Float64()
					if n != 1 || got64[0].Amount != wantF64 {
						t.Fatalf("float64 got %v, want %v", got64[0].Amount, wantF64)
					}

					r32 := NewGenericReader[f32Row](bytes.NewReader(data), schema)
					got32 := make([]f32Row, 1)
					n, err = r32.Read(got32)
					r32.Close()
					if err != nil && err != io.EOF {
						t.Fatalf("read float32: %v", err)
					}
					wantF32 := float32(wantF64)
					if n != 1 || got32[0].Amount != wantF32 {
						t.Fatalf("float32 got %v, want %v", got32[0].Amount, wantF32)
					}
				}
			})
		}
	})
}
