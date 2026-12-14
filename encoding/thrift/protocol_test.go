package thrift_test

import (
	"bytes"
	"io"
	"log"
	"reflect"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
)

var protocolReadWriteTests = [...]struct {
	scenario string
	read     any
	write    any
	values   []any
}{
	{
		scenario: "bool",
		read:     thrift.Reader.ReadBool,
		write:    thrift.Writer.WriteBool,
		values:   []any{false, true},
	},

	{
		scenario: "int8",
		read:     thrift.Reader.ReadInt8,
		write:    thrift.Writer.WriteInt8,
		values:   []any{int8(0), int8(1), int8(-1)},
	},

	{
		scenario: "int16",
		read:     thrift.Reader.ReadInt16,
		write:    thrift.Writer.WriteInt16,
		values:   []any{int16(0), int16(1), int16(-1)},
	},

	{
		scenario: "int32",
		read:     thrift.Reader.ReadInt32,
		write:    thrift.Writer.WriteInt32,
		values:   []any{int32(0), int32(1), int32(-1)},
	},

	{
		scenario: "int64",
		read:     thrift.Reader.ReadInt64,
		write:    thrift.Writer.WriteInt64,
		values:   []any{int64(0), int64(1), int64(-1)},
	},

	{
		scenario: "float64",
		read:     thrift.Reader.ReadFloat64,
		write:    thrift.Writer.WriteFloat64,
		values:   []any{float64(0), float64(1), float64(-1)},
	},

	{
		scenario: "bytes",
		read:     thrift.Reader.ReadBytes,
		write:    thrift.Writer.WriteBytes,
		values: []any{
			[]byte(""),
			[]byte("A"),
			[]byte("1234567890"),
			bytes.Repeat([]byte("qwertyuiop"), 100),
		},
	},

	{
		scenario: "string",
		read:     thrift.Reader.ReadString,
		write:    thrift.Writer.WriteString,
		values: []any{
			"",
			"A",
			"1234567890",
			strings.Repeat("qwertyuiop", 100),
		},
	},

	{
		scenario: "message",
		read:     thrift.Reader.ReadMessage,
		write:    thrift.Writer.WriteMessage,
		values: []any{
			thrift.Message{},
			thrift.Message{Type: thrift.Call, Name: "Hello", SeqID: 10},
			thrift.Message{Type: thrift.Reply, Name: "World", SeqID: 11},
			thrift.Message{Type: thrift.Exception, Name: "Foo", SeqID: 40},
			thrift.Message{Type: thrift.Oneway, Name: "Bar", SeqID: 42},
		},
	},

	{
		scenario: "field",
		read:     thrift.Reader.ReadField,
		write:    thrift.Writer.WriteField,
		values: []any{
			thrift.Field{ID: 101, Type: thrift.TRUE},
			thrift.Field{ID: 102, Type: thrift.FALSE},
			thrift.Field{ID: 103, Type: thrift.I8},
			thrift.Field{ID: 104, Type: thrift.I16},
			thrift.Field{ID: 105, Type: thrift.I32},
			thrift.Field{ID: 106, Type: thrift.I64},
			thrift.Field{ID: 107, Type: thrift.DOUBLE},
			thrift.Field{ID: 108, Type: thrift.BINARY},
			thrift.Field{ID: 109, Type: thrift.LIST},
			thrift.Field{ID: 110, Type: thrift.SET},
			thrift.Field{ID: 111, Type: thrift.MAP},
			thrift.Field{ID: 112, Type: thrift.STRUCT},
			thrift.Field{},
		},
	},

	{
		scenario: "list",
		read:     thrift.Reader.ReadList,
		write:    thrift.Writer.WriteList,
		values: []any{
			thrift.List{},
			thrift.List{Size: 0, Type: thrift.BOOL},
			thrift.List{Size: 1, Type: thrift.I8},
			thrift.List{Size: 1000, Type: thrift.BINARY},
		},
	},

	{
		scenario: "map",
		read:     thrift.Reader.ReadMap,
		write:    thrift.Writer.WriteMap,
		values: []any{
			thrift.Map{},
			thrift.Map{Size: 1, Key: thrift.BINARY, Value: thrift.MAP},
			thrift.Map{Size: 1000, Key: thrift.BINARY, Value: thrift.LIST},
		},
	},
}

var protocols = [...]struct {
	name  string
	proto thrift.Protocol
}{
	{
		name:  "binary(default)",
		proto: &thrift.BinaryProtocol{},
	},

	{
		name: "binary(non-strict)",
		proto: &thrift.BinaryProtocol{
			NonStrict: true,
		},
	},

	{
		name:  "compact",
		proto: &thrift.CompactProtocol{},
	},
}

func TestProtocols(t *testing.T) {
	for _, test := range protocols {
		t.Run(test.name, func(t *testing.T) { testProtocolReadWriteValues(t, test.proto) })
	}
}

func testProtocolReadWriteValues(t *testing.T, p thrift.Protocol) {
	for _, test := range protocolReadWriteTests {
		t.Run(test.scenario, func(t *testing.T) {
			b := new(bytes.Buffer)
			r := p.NewReader(b)
			w := p.NewWriter(b)

			for _, value := range test.values {
				ret := reflect.ValueOf(test.write).Call([]reflect.Value{
					reflect.ValueOf(w),
					reflect.ValueOf(value),
				})
				if err, _ := reflect.TypeAssert[error](ret[0]); err != nil {
					t.Fatal("encoding:", err)
				}
			}

			for _, value := range test.values {
				ret := reflect.ValueOf(test.read).Call([]reflect.Value{
					reflect.ValueOf(r),
				})
				if err, _ := reflect.TypeAssert[error](ret[1]); err != nil {
					t.Fatal("decoding:", err)
				}
				if res := ret[0].Interface(); !reflect.DeepEqual(value, res) {
					t.Errorf("value mismatch:\nwant: %#v\ngot:  %#v", value, res)
				}
			}

			if b.Len() != 0 {
				t.Errorf("unexpected trailing bytes: %d", b.Len())
			}
		})
	}
}

func TestCompactFieldHeader(t *testing.T) {
	p := new(thrift.CompactProtocol)
	for _, id := range []int16{-100, -1, 0, 1, 5, 15, 16, 100, 32767} {
		for _, delta := range []bool{false, true} {
			for typ := thrift.TRUE; typ <= thrift.UUID; typ++ {
				field := thrift.Field{ID: id, Type: typ, Delta: delta}
				var buf bytes.Buffer
				if err := p.NewWriter(&buf).WriteField(field); err != nil {
					t.Fatal(err)
				}
				want := field
				if id < 1 || id > 15 {
					want.Delta = false
				}
				got, err := p.NewReaderFromBytes(buf.Bytes()).ReadField()
				if err != nil || got != want {
					t.Errorf("WriteField(%#v) wrote %x: got %#v, %v; want %#v", field, buf.Bytes(), got, err, want)
				}
			}
		}
	}
}

func TestCompactEncodeFuncWithoutFlags(t *testing.T) {
	v := struct {
		Skip   int32 `thrift:"1"`
		Choice Union `thrift:"5"`
		Next   int32 `thrift:"6"`
	}{Choice: Union{Value: &UnionEmpty{}}, Next: 9}
	var buf bytes.Buffer
	w := new(thrift.CompactProtocol).NewWriter(&buf)
	encode := thrift.EncodeFuncOf(reflect.TypeOf(v), make(thrift.EncodeFuncCache))
	for _, writer := range []thrift.Writer{w, thrift.NewDebugWriter(w, log.New(io.Discard, "", 0))} {
		buf.Reset()
		if err := encode(writer, reflect.ValueOf(v), 0); err != nil {
			t.Fatal(err)
		}
		// Both first fields use deltas from zero. The next ID is absolute.
		want := []byte{0x5c, 0x4c, 0, 0, 0x05, 12, 18, 0}
		if !bytes.Equal(buf.Bytes(), want) {
			t.Errorf("%T encoded %x, want %x", writer, buf.Bytes(), want)
		}
	}
}

// TestBoolDecoding tests that the boolean decoder treats both 0 and 2 as false.
func TestBoolDecoding(t *testing.T) {
	for _, test := range protocols {
		t.Run(test.name, func(t *testing.T) {
			testCases := []struct {
				byteValue     byte
				expectedValue bool
				description   string
			}{
				{0, false, "byte value 0 should decode as false"},
				{1, true, "byte value 1 should decode as true"},
				{2, false, "byte value 2 should decode as false"},
				{3, true, "byte value 3 should decode as true"},
				{255, true, "byte value 255 should decode as true"},
			}

			for _, tc := range testCases {
				t.Run(tc.description, func(t *testing.T) {
					// Create a buffer with the test byte value.
					b := bytes.NewBuffer([]byte{tc.byteValue})
					r := test.proto.NewReader(b)

					// Read the boolean value.
					result, err := r.ReadBool()
					if err != nil {
						t.Fatalf("failed to read bool: %v", err)
					}

					if result != tc.expectedValue {
						t.Errorf("byte value %d: expected %v, got %v", tc.byteValue, tc.expectedValue, result)
					}
				})
			}
		})
	}
}
