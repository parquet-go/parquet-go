package parquet_test

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
)

func TestSchemaOf(t *testing.T) {
	tests := []struct {
		value any
		print string
	}{
		{
			value: new(struct{ Name string }),
			print: `message {
	required binary Name (STRING);
}`,
		},

		{
			value: new(struct {
				X int
				Y int
			}),
			print: `message {
	required int64 X (INT(64,true));
	required int64 Y (INT(64,true));
}`,
		},

		{
			value: new(struct {
				X float32
				Y float32
			}),
			print: `message {
	required float X;
	required float Y;
}`,
		},

		{
			value: new(struct {
				Inner struct {
					FirstName string `parquet:"first_name"`
					LastName  string `parquet:"last_name"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		required binary first_name (STRING);
		required binary last_name (STRING);
	}
}`,
		},

		{
			value: new(struct {
				Short float32 `parquet:"short,split"`
				Long  float64 `parquet:"long,split"`
			}),
			print: `message {
	required float short;
	required double long;
}`,
		},

		{
			value: new(struct {
				Short *float32 `parquet:"short,split"`
				Long  *float64 `parquet:"long,split"`
			}),
			print: `message {
	optional float short;
	optional double long;
}`,
		},

		{
			value: new(struct {
				Inner struct {
					FirstName          string `parquet:"first_name"`
					ShouldNotBePresent string `parquet:"-"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		required binary first_name (STRING);
	}
}`,
		},

		{
			value: new(struct {
				Inner struct {
					FirstName    string `parquet:"first_name"`
					MyNameIsDash string `parquet:"-,"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		required binary first_name (STRING);
		required binary - (STRING);
	}
}`,
		},

		{
			value: new(struct {
				Inner struct {
					TimestampMillis int64 `parquet:"timestamp_millis,timestamp"`
					TimestampMicros int64 `parquet:"timestamp_micros,timestamp(microsecond)"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		required int64 timestamp_millis (TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS));
		required int64 timestamp_micros (TIMESTAMP(isAdjustedToUTC=true,unit=MICROS));
	}
}`,
		},

		{
			value: new(struct {
				Inner struct {
					TimeMillis int32         `parquet:"time_millis,time"`
					TimeMicros int64         `parquet:"time_micros,time(microsecond)"`
					TimeDur    time.Duration `parquet:"time_dur,time"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		required int32 time_millis (TIME(isAdjustedToUTC=true,unit=MILLIS));
		required int64 time_micros (TIME(isAdjustedToUTC=true,unit=MICROS));
		required int64 time_dur (TIME(isAdjustedToUTC=true,unit=NANOS));
	}
}`,
		},

		// Issue #442: Test *time.Duration with time tag
		{
			value: new(struct {
				Inner struct {
					TimeDurPtr   *time.Duration `parquet:"time_dur_ptr,time"`
					TimeDurPtrMs *time.Duration `parquet:"time_dur_ptr_ms,time(millisecond)"`
					TimeDurPtrUs *time.Duration `parquet:"time_dur_ptr_us,time(microsecond)"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		optional int64 time_dur_ptr (TIME(isAdjustedToUTC=true,unit=NANOS));
		optional int32 time_dur_ptr_ms (TIME(isAdjustedToUTC=true,unit=MILLIS));
		optional int64 time_dur_ptr_us (TIME(isAdjustedToUTC=true,unit=MICROS));
	}
}`,
		},

		{
			value: new(struct {
				Name string `parquet:",json"`
			}),
			print: `message {
	required binary Name (JSON);
}`,
		},

		{
			value: new(struct {
				A map[int64]string `parquet:"," parquet-key:",timestamp"`
				B map[int64]string
			}),
			print: `message {
	required group A (MAP) {
		repeated group key_value {
			required int64 key (TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS));
			required binary value (STRING);
		}
	}
	required group B (MAP) {
		repeated group key_value {
			required int64 key (INT(64,true));
			required binary value (STRING);
		}
	}
}`,
		},

		{
			value: new(struct {
				A map[int64]string `parquet:",optional" parquet-value:",json"`
			}),
			print: `message {
	optional group A (MAP) {
		repeated group key_value {
			required int64 key (INT(64,true));
			required binary value (JSON);
		}
	}
}`,
		},

		{
			value: new(struct {
				A map[int64]string `parquet:",optional"`
			}),
			print: `message {
	optional group A (MAP) {
		repeated group key_value {
			required int64 key (INT(64,true));
			required binary value (STRING);
		}
	}
}`,
		},

		{
			value: new(struct {
				A map[int64]string `parquet:",optional" parquet-value:",json" parquet-key:",timestamp(microsecond)"`
			}),
			print: `message {
	optional group A (MAP) {
		repeated group key_value {
			required int64 key (TIMESTAMP(isAdjustedToUTC=true,unit=MICROS));
			required binary value (JSON);
		}
	}
}`,
		},
		{
			value: new(struct {
				A struct {
					B string `parquet:"b,id(2)"`
				} `parquet:"a,id(1)"`
				C map[string]string `parquet:"c,id(3)"`
				D []string          `parquet:"d,id(4)"`
				E string            `parquet:"e,optional,id(5)"`
			}),
			print: `message {
	required group a = 1 {
		required binary b (STRING) = 2;
	}
	required group c (MAP) = 3 {
		repeated group key_value {
			required binary key (STRING);
			required binary value (STRING);
		}
	}
	repeated binary d (STRING) = 4;
	optional binary e (STRING) = 5;
}`,
		},
		{
			value: new(struct {
				Time time.Time `parquet:"time,delta"`
			}),
			print: `message {
	required int64 time (TIMESTAMP(isAdjustedToUTC=true,unit=NANOS));
}`,
		},
		{
			value: new(struct {
				Inner struct {
					TimestampAdjusted    int64 `parquet:"timestamp_adjusted_utc,timestamp(millisecond:utc)"`
					TimestampNotAdjusted int64 `parquet:"timestamp_not_adjusted_utc,timestamp(millisecond:local)"`
				} `parquet:"inner,optional"`
			}),
			print: `message {
	optional group inner {
		required int64 timestamp_adjusted_utc (TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS));
		required int64 timestamp_not_adjusted_utc (TIMESTAMP(isAdjustedToUTC=false,unit=MILLIS));
	}
}`,
		},
		{
			value: new(struct {
				Byte          []byte `parquet:"b"`
				String        string `parquet:"s"`
				ByteAsString  []byte `parquet:"bs,string"`
				StringAsBytes string `parquet:"sb,bytes"`
			}),
			print: `message {
	required binary b;
	required binary s (STRING);
	required binary bs (STRING);
	required binary sb;
}`,
		},
		{
			value: new(struct {
				A struct {
					B []string `parquet:"b,id(2),list" parquet-element:",id(3)"`
				} `parquet:"a,id(1)"`
				D []string `parquet:"d,id(4),list"`
				E []int    `parquet:"e,id(5),list" parquet-element:",id(6)"`
				F []string `parquet:"f,id(7),list" parquet-element:",id(8),json"`
				G []struct {
					H string `parquet:"h,id(12)"`
					I int    `parquet:"i,id(13)"`
				} `parquet:"g,id(9),list" parquet-element:",id(11)"`
			}),
			print: `message {
	required group a = 1 {
		required group b (LIST) = 2 {
			repeated group list {
				required binary element (STRING) = 3;
			}
		}
	}
	required group d (LIST) = 4 {
		repeated group list {
			required binary element (STRING);
		}
	}
	required group e (LIST) = 5 {
		repeated group list {
			required int64 element (INT(64,true)) = 6;
		}
	}
	required group f (LIST) = 7 {
		repeated group list {
			required binary element (JSON) = 8;
		}
	}
	required group g (LIST) = 9 {
		repeated group list {
			required group element = 11 {
				required binary h (STRING) = 12;
				required int64 i (INT(64,true)) = 13;
			}
		}
	}
}`,
		},
		{
			value: new(struct {
				ArrayOfArrays [][]int32 `parquet:"array_of_arrays,list" parquet-element:",list"`
			}),
			print: `message {
	required group array_of_arrays (LIST) {
		repeated group list {
			required group element (LIST) {
				repeated group list {
					required int32 element (INT(32,true));
				}
			}
		}
	}
}`,
		},
		// Test that nested slices under a `list` tag become LIST at every
		// level implicitly, with no explicit parquet-element tag needed.
		{
			value: new(struct {
				Matrix [][]int32   `parquet:"matrix,list"`
				Cube   [][][]int64 `parquet:"cube,list"`
			}),
			print: `message {
	required group matrix (LIST) {
		repeated group list {
			required group element (LIST) {
				repeated group list {
					required int32 element (INT(32,true));
				}
			}
		}
	}
	required group cube (LIST) {
		repeated group list {
			required group element (LIST) {
				repeated group list {
					required group element (LIST) {
						repeated group list {
							required int64 element (INT(64,true));
						}
					}
				}
			}
		}
	}
}`,
		},
		{
			value: new(struct {
				A [16]byte `parquet:",uuid"`
				B string   `parquet:",uuid"`
			}),
			print: `message {
	required fixed_len_byte_array(16) A (UUID);
	required fixed_len_byte_array(16) B (UUID);
}`,
		},

		// Test that protobuf tag names are used as column names
		{
			value: new(struct {
				UserId    string `protobuf:"bytes,1,opt,name=user_id,proto3"`
				FirstName string `protobuf:"bytes,2,opt,name=first_name,json=firstName,proto3"`
			}),
			print: `message {
	required binary user_id (STRING);
	required binary first_name (STRING);
}`,
		},

		// Test that explicit parquet tag name takes precedence over protobuf tag name
		{
			value: new(struct {
				UserId string `protobuf:"bytes,1,opt,name=proto_user_id,proto3" parquet:"parquet_user_id"`
			}),
			print: `message {
	required binary parquet_user_id (STRING);
}`,
		},

		// Test that explicit parquet tag name takes precedence over protobuf tag name when go field name matches parquet name
		{
			value: new(struct {
				MyKey int64 `protobuf:"varint,1,opt,name=my_key,proto3" parquet:"MyKey"` // Index into string table
			}),
			print: `message {
	required int64 MyKey (INT(64,true));
}`,
		},

		// Test protobuf tags with nested structs
		{
			value: new(struct {
				User struct {
					Id   int64  `protobuf:"varint,1,opt,name=id,proto3"`
					Name string `protobuf:"bytes,2,opt,name=name,proto3"`
				} `protobuf:"bytes,1,opt,name=user,proto3"`
			}),
			print: `message {
	required group user {
		required int64 id (INT(64,true));
		required binary name (STRING);
	}
}`,
		},

		{
			value: new(struct {
				I8  int8   `parquet:"i8"`
				U8  uint8  `parquet:"u8"`
				I16 int16  `parquet:"i16"`
				U16 uint16 `parquet:"u16"`
			}),
			print: `message {
	required int32 i8 (INT(8,true));
	required int32 u8 (INT(8,false));
	required int32 i16 (INT(16,true));
	required int32 u16 (INT(16,false));
}`,
		},

		// int(n) / uint(n) tags
		{
			value: new(struct {
				I8  int `parquet:"i8,int(8)"`
				I16 int `parquet:"i16,int(16)"`
				I32 int `parquet:"i32,int(32)"`
				I64 int `parquet:"i64,int(64)"`
			}),
			print: `message {
	required int32 i8 (INT(8,true));
	required int32 i16 (INT(16,true));
	required int32 i32 (INT(32,true));
	required int64 i64 (INT(64,true));
}`,
		},
		{
			value: new(struct {
				U8  uint `parquet:"u8,uint(8)"`
				U16 uint `parquet:"u16,uint(16)"`
				U32 uint `parquet:"u32,uint(32)"`
				U64 uint `parquet:"u64,uint(64)"`
			}),
			print: `message {
	required int32 u8 (INT(8,false));
	required int32 u16 (INT(16,false));
	required int32 u32 (INT(32,false));
	required int64 u64 (INT(64,false));
}`,
		},

		// Override: int32 field with uint(16) tag
		{
			value: new(struct {
				V int32 `parquet:"v,uint(16)"`
			}),
			print: `message {
	required int32 v (INT(16,false));
}`,
		},

		// Override: uint64 field with int(32) tag
		{
			value: new(struct {
				V uint64 `parquet:"v,int(32)"`
			}),
			print: `message {
	required int32 v (INT(32,true));
}`,
		},

		// Optional pointer with int tag
		{
			value: new(struct {
				V *int32 `parquet:"v,int(16)"`
			}),
			print: `message {
	optional int32 v (INT(16,true));
}`,
		},

		// Native small types with explicit tags
		{
			value: new(struct {
				I8  int8   `parquet:"i8,int(8)"`
				U16 uint16 `parquet:"u16,uint(16)"`
			}),
			print: `message {
	required int32 i8 (INT(8,true));
	required int32 u16 (INT(16,false));
}`,
		},

		// Optional pointer with date tag (*int32)
		{
			value: new(struct {
				Date *int32 `parquet:"date,date"`
			}),
			print: `message {
	optional int32 date (DATE);
}`,
		},

		// Optional pointer with timestamp tag (*int64)
		{
			value: new(struct {
				Timestamp *int64 `parquet:"timestamp,timestamp"`
			}),
			print: `message {
	optional int64 timestamp (TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS));
}`,
		},

		// Optional pointers with enum and uuid tags
		{
			value: new(struct {
				Enum       *string   `parquet:"enum,enum"`
				UUIDString *string   `parquet:"uuid_string,uuid"`
				UUIDBytes  *[16]byte `parquet:"uuid_bytes,uuid,optional"`
			}),
			print: `message {
	optional binary enum (ENUM);
	optional fixed_len_byte_array(16) uuid_string (UUID);
	optional fixed_len_byte_array(16) uuid_bytes (UUID);
}`,
		},

		// Whitespace after commas in option lists is tolerated.
		{
			value: new(struct {
				Name string `parquet:"name, optional"`
			}),
			print: `message {
	optional binary name (STRING);
}`,
		},
	}

	for _, test := range tests {
		t.Run("", func(t *testing.T) {
			schema := parquet.SchemaOf(test.value)

			if s := schema.String(); s != test.print {
				t.Errorf("\nexpected:\n\n%s\n\nfound:\n\n%s\n", test.print, s)
			}
		})
	}
}

// Nested slices tagged `list` round-trip exactly at every depth, including
// the empty-inner shapes that distinguish LIST from bare repetition.
func TestNestedSliceListRoundTrip(t *testing.T) {
	type Row struct {
		Matrix [][]int32   `parquet:"matrix,list"`
		Cube   [][][]int64 `parquet:"cube,list"`
	}
	rows := []Row{
		{
			Matrix: [][]int32{{1, 2}, {}, {3}},
			Cube:   [][][]int64{{{1}, {2, 3}}, {{4, 5, 6}}},
		},
		{
			Matrix: [][]int32{},
			Cube:   [][][]int64{{}},
		},
		{
			Matrix: [][]int32{{}},
			Cube:   [][][]int64{{{}}},
		},
	}

	buf := new(bytes.Buffer)
	w := parquet.NewGenericWriter[Row](buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	r := parquet.NewGenericReader[Row](bytes.NewReader(buf.Bytes()))
	got := make([]Row, len(rows))
	n, err := r.Read(got)
	if err != nil && err != io.EOF {
		t.Fatalf("read: %v", err)
	}
	if n != len(rows) {
		t.Fatalf("read %d rows, want %d", n, len(rows))
	}
	for i := range rows {
		if !reflect.DeepEqual(rows[i], got[i]) {
			t.Errorf("row %d mismatch:\nwant %+v\ngot  %+v", i, rows[i], got[i])
		}
	}
}

func TestInvalidSchemaOf(t *testing.T) {
	tests := []struct {
		value any
		panic string
	}{
		// Date tags must be int32
		{
			value: new(struct {
				Date float32 `parquet:",date"`
			}),
			panic: `date is an invalid parquet tag: Date float32 [date]`,
		},

		// Time tags must be int32 or int64. Additionally:
		// - int32 must be millisecond
		// - int64 must be microsecond or nanosecond
		// - Duration (int64) can use any valid time unit (millisecond, microsecond, or nanosecond)
		// - If the unit is the problem, it is part of the message.
		{
			value: new(struct {
				Time float32 `parquet:",time"`
			}),
			panic: `time is an invalid parquet tag: Time float32 [time]`,
		},
		{
			value: new(struct {
				Time int32 `parquet:",time(microsecond)"`
			}),
			panic: `time(microsecond) is an invalid parquet tag: Time int32 [time(microsecond)]`,
		},
		{
			value: new(struct {
				Time int32 `parquet:",time(nanosecond)"`
			}),
			panic: `time(nanosecond) is an invalid parquet tag: Time int32 [time(nanosecond)]`,
		},
		{
			value: new(struct {
				Time int64 `parquet:",time(millisecond)"`
			}),
			panic: `time(millisecond) is an invalid parquet tag: Time int64 [time(millisecond)]`,
		},
		{
			value: new(struct {
				Time int64 `parquet:",time(notasecond)"`
			}),
			panic: `time(notasecond) is an invalid parquet tag: Time int64 [time(notasecond)]`,
		},
		{
			value: new(struct {
				Time int64 `parquet:",time(microsecond:foo)"`
			}),
			panic: `time(microsecond:foo) is an invalid parquet tag: Time int64 [time(microsecond:foo)]`,
		},

		// Timestamp tags must be int64 or time.Time
		// Additionally, if the unit is the problem, it is part of the message.
		{
			value: new(struct {
				Timestamp float32 `parquet:",timestamp"`
			}),
			panic: `timestamp is an invalid parquet tag: Timestamp float32 [timestamp]`,
		},
		{
			value: new(struct {
				Timestamp int32 `parquet:",timestamp"`
			}),
			panic: `timestamp is an invalid parquet tag: Timestamp int32 [timestamp]`,
		},
		{
			value: new(struct {
				Timestamp int32 `parquet:",timestamp(microsecond)"`
			}),
			panic: `timestamp is an invalid parquet tag: Timestamp int32 [timestamp]`,
		},
		{
			value: new(struct {
				Timestamp int64 `parquet:",timestamp(notasecond)"`
			}),
			panic: `timestamp(notasecond) is an invalid parquet tag: Timestamp int64 [timestamp(notasecond)]`,
		},
		{
			value: new(struct {
				Timestamp time.Time `parquet:",timestamp(notasecond)"`
			}),
			panic: `timestamp(notasecond) is an invalid parquet tag: Timestamp time.Time [timestamp(notasecond)]`,
		},
		{
			value: new(struct {
				Timestamp time.Time `parquet:",timestamp(millisecond:foo)"`
			}),
			panic: `timestamp(millisecond:foo) is an invalid parquet tag: Timestamp time.Time [timestamp(millisecond:foo)]`,
		},
		{
			value: new(struct {
				Timestamp time.Time `parquet:",timestamp(millisecond:utc:local)"`
			}),
			panic: `timestamp(millisecond:utc:local) is an invalid parquet tag: Timestamp time.Time [timestamp(millisecond:utc:local)]`,
		},

		// int(n) / uint(n) invalid tags
		{
			value: new(struct {
				V int `parquet:",int(24)"`
			}),
			panic: `int(24) is an invalid parquet tag: V int [int(24)]`,
		},
		{
			value: new(struct {
				V int `parquet:",int(128)"`
			}),
			panic: `int(128) is an invalid parquet tag: V int [int(128)]`,
		},
		{
			value: new(struct {
				V float32 `parquet:",int(32)"`
			}),
			panic: `int is an invalid parquet tag: V float32 [int]`,
		},
		{
			value: new(struct {
				V string `parquet:",uint(16)"`
			}),
			panic: `uint is an invalid parquet tag: V string [uint]`,
		},
		{
			value: new(struct {
				V int `parquet:",int(abc)"`
			}),
			panic: `int(abc) is an invalid parquet tag: V int [int(abc)]`,
		},
		{
			value: new(struct {
				V int `parquet:",int"`
			}),
			panic: `int() is an invalid parquet tag: V int [int()]`,
		},
		// Unrecognized options on regular struct fields must panic via
		// throwUnknownTag, mirroring the existing strict behavior for map
		// option tags. xitongsys/parquet-go-style tags (type=, convertedtype=,
		// repetitiontype=) are the most common offenders.
		{
			value: new(struct {
				Date time.Time `parquet:"date, type=INT64, convertedtype=TIMESTAMP_MILLIS"`
			}),
			panic: `type=INT64 is an unrecognized parquet tag: date time.Time [type=INT64]`,
		},
		{
			value: new(struct {
				Date time.Time `parquet:"date,convertedtype=TIMESTAMP_MILLIS"`
			}),
			panic: `convertedtype=TIMESTAMP_MILLIS is an unrecognized parquet tag: date time.Time [convertedtype=TIMESTAMP_MILLIS]`,
		},
		{
			value: new(struct {
				V int `parquet:",foobar"`
			}),
			panic: `foobar is an unrecognized parquet tag: V int [foobar]`,
		},
		{
			value: new(struct {
				V int `parquet:",foo(bar)"`
			}),
			panic: `foo(bar) is an unrecognized parquet tag: V int [foo(bar)]`,
		},
	}

	for _, test := range tests {
		ft := reflect.TypeOf(test.value).Elem().Field(0)
		t.Run(ft.Type.String()+" `"+ft.Tag.Get("parquet")+"`", func(t *testing.T) {
			defer func() {
				p := recover()
				if p == nil {
					t.Fatal("expected panic:", test.panic)
				}
				if p != test.panic {
					t.Fatalf("panic: got %q want %q", p, test.panic)
				}
			}()
			_ = parquet.SchemaOf(test.value)
		})
	}
}

func TestSchemaRoundTrip(t *testing.T) {
	shreddedVariant := func(n parquet.Node) parquet.Node {
		v, err := parquet.ShreddedVariant(n)
		if err != nil {
			t.Fatalf("ShreddedVariant(%v) should not have failed but did: %v", n, err)
		}
		return v
	}
	// We create a schemas with all supported kinds, cardinalities, logical types, etc
	tests := []struct {
		name         string
		schema       *parquet.Schema
		roundTripped string
	}{
		{
			name: "bytes_strings_etc",
			schema: parquet.NewSchema("root", parquet.Group{
				"bytes_strings_etc": parquet.Optional(parquet.Group{
					"bson":         parquet.BSON(),
					"bytearray":    parquet.Leaf(parquet.ByteArrayType),
					"enum":         parquet.Enum(),
					"fixedbytes10": parquet.Leaf(parquet.FixedLenByteArrayType(10)),
					"fixedbytes20": parquet.Leaf(parquet.FixedLenByteArrayType(20)),
					"json":         parquet.JSON(),
					"string":       parquet.String(),
					"uuid":         parquet.UUID(),
				}),
			}),
			roundTripped: `message root {
	optional group bytes_strings_etc {
		required binary bson (BSON);
		required binary bytearray;
		required binary enum (ENUM);
		required fixed_len_byte_array(10) fixedbytes10;
		required fixed_len_byte_array(20) fixedbytes20;
		required binary json (JSON);
		required binary string (STRING);
		required fixed_len_byte_array(16) uuid (UUID);
	}
}`,
		},
		{
			name: "dates_times",
			schema: parquet.NewSchema("root", parquet.Group{
				"dates_times": parquet.Optional(parquet.Group{
					"date":                              parquet.Date(),
					"time_micros":                       parquet.Time(parquet.Microsecond),
					"time_millis":                       parquet.Time(parquet.Millisecond),
					"time_millis_not_utc_adjusted":      parquet.TimeAdjusted(parquet.Millisecond, false),
					"time_nanos":                        parquet.Time(parquet.Nanosecond),
					"timestamp_micros":                  parquet.Timestamp(parquet.Microsecond),
					"timestamp_millis":                  parquet.Timestamp(parquet.Millisecond),
					"timestamp_millis_not_utc_adjusted": parquet.TimestampAdjusted(parquet.Millisecond, false),
					"timestamp_nanos":                   parquet.Timestamp(parquet.Nanosecond),
				}),
			}),
			roundTripped: `message root {
	optional group dates_times {
		required int32 date (DATE);
		required int64 time_micros (TIME(isAdjustedToUTC=true,unit=MICROS));
		required int32 time_millis (TIME(isAdjustedToUTC=true,unit=MILLIS));
		required int32 time_millis_not_utc_adjusted (TIME(isAdjustedToUTC=false,unit=MILLIS));
		required int64 time_nanos (TIME(isAdjustedToUTC=true,unit=NANOS));
		required int64 timestamp_micros (TIMESTAMP(isAdjustedToUTC=true,unit=MICROS));
		required int64 timestamp_millis (TIMESTAMP(isAdjustedToUTC=true,unit=MILLIS));
		required int64 timestamp_millis_not_utc_adjusted (TIMESTAMP(isAdjustedToUTC=false,unit=MILLIS));
		required int64 timestamp_nanos (TIMESTAMP(isAdjustedToUTC=true,unit=NANOS));
	}
}`,
		},
		{
			name: "field_ids",
			schema: parquet.NewSchema("root", parquet.Group{
				"field_ids": parquet.Optional(parquet.Group{
					"f1":  parquet.FieldID(parquet.String(), 1),
					"f2":  parquet.FieldID(parquet.Int(32), 2),
					"f3":  parquet.FieldID(parquet.Uint(64), 3),
					"f4":  parquet.FieldID(parquet.Leaf(parquet.ByteArrayType), 4),
					"f_1": parquet.FieldID(parquet.String(), -1),
				}),
			}),
			roundTripped: `message root {
	optional group field_ids {
		required binary f1 (STRING) = 1;
		required int32 f2 (INT(32,true)) = 2;
		required int64 f3 (INT(64,false)) = 3;
		required binary f4 = 4;
		required binary f_1 (STRING) = -1;
	}
}`,
		},
		{
			name: "floats_and_decimals",
			schema: parquet.NewSchema("root", parquet.Group{
				"floats_and_decimals": parquet.Optional(parquet.Group{
					"decimal_bytes30": parquet.Decimal(3, 30, parquet.ByteArrayType),
					"decimal_fixed20": parquet.Decimal(2, 20, parquet.FixedLenByteArrayType(9)),
					"decimal_int15":   parquet.Decimal(1, 15, parquet.Int64Type),
					"decimal_int5":    parquet.Decimal(0, 5, parquet.Int32Type),
					"double":          parquet.Leaf(parquet.DoubleType),
					"float":           parquet.Leaf(parquet.FloatType),
				}),
			}),
			roundTripped: `message root {
	optional group floats_and_decimals {
		required binary decimal_bytes30 (DECIMAL(30,3));
		required fixed_len_byte_array(9) decimal_fixed20 (DECIMAL(20,2));
		required int64 decimal_int15 (DECIMAL(15,1));
		required int32 decimal_int5 (DECIMAL(5,0));
		required double double;
		required float float;
	}
}`,
		},
		{
			name: "ints",
			schema: parquet.NewSchema("root", parquet.Group{
				"ints": parquet.Optional(parquet.Group{
					"int16":  parquet.Int(16),
					"int32":  parquet.Leaf(parquet.Int32Type),
					"int32l": parquet.Int(32),
					"int64l": parquet.Int(64),
					"int64":  parquet.Leaf(parquet.Int64Type),
					"int8":   parquet.Int(8),
					"int96":  parquet.Leaf(parquet.Int96Type),
					"uint16": parquet.Uint(16),
					"uint32": parquet.Uint(32),
					"uint8":  parquet.Uint(8),
					"uint64": parquet.Uint(64),
				}),
			}),
			roundTripped: `message root {
	optional group ints {
		required int32 int16 (INT(16,true));
		required int32 int32 (INT(32,true));
		required int32 int32l (INT(32,true));
		required int64 int64 (INT(64,true));
		required int64 int64l (INT(64,true));
		required int32 int8 (INT(8,true));
		required int96 int96;
		required int32 uint16 (INT(16,false));
		required int32 uint32 (INT(32,false));
		required int64 uint64 (INT(64,false));
		required int32 uint8 (INT(8,false));
	}
}`,
		},
		{
			name: "lists",
			schema: parquet.NewSchema("root", parquet.Group{
				"lists": parquet.Optional(parquet.Group{
					"groups": parquet.List(parquet.Optional(parquet.Group{
						"a": parquet.String(),
						"b": parquet.Int(32),
					})),
					"ints":    parquet.List(parquet.Int(32)),
					"strings": parquet.Optional(parquet.List(parquet.String())),
				}),
			}),
			roundTripped: `message root {
	optional group lists {
		required group groups (LIST) {
			repeated group list {
				optional group element {
					required binary a (STRING);
					required int32 b (INT(32,true));
				}
			}
		}
		required group ints (LIST) {
			repeated group list {
				required int32 element (INT(32,true));
			}
		}
		optional group strings (LIST) {
			repeated group list {
				required binary element (STRING);
			}
		}
	}
}`,
		},
		{
			name: "maps",
			schema: parquet.NewSchema("root", parquet.Group{
				"maps": parquet.Optional(parquet.Group{
					"ints2ints":    parquet.Map(parquet.Int(32), parquet.Int(32)),
					"ints2strings": parquet.Optional(parquet.Map(parquet.Int(32), parquet.String())),
					"strings2groups": parquet.Map(parquet.String(), parquet.Optional(parquet.Group{
						"a": parquet.String(),
						"b": parquet.Int(32),
					})),
				}),
			}),
			roundTripped: `message root {
	optional group maps {
		required group ints2ints (MAP) {
			repeated group key_value {
				required int32 key (INT(32,true));
				required int32 value (INT(32,true));
			}
		}
		optional group ints2strings (MAP) {
			repeated group key_value {
				required int32 key (INT(32,true));
				required binary value (STRING);
			}
		}
		required group strings2groups (MAP) {
			repeated group key_value {
				required binary key (STRING);
				optional group value {
					required binary a (STRING);
					required int32 b (INT(32,true));
				}
			}
		}
	}
}`,
		},
		{
			name: "repeated_fields",
			schema: parquet.NewSchema("root", parquet.Group{
				"repeated_fields": parquet.Optional(parquet.Group{
					"groups": parquet.Repeated(parquet.Group{
						"a": parquet.String(),
						"b": parquet.Int(32),
					}),
					"ints":    parquet.Repeated(parquet.Int(32)),
					"strings": parquet.Repeated(parquet.String()),
				}),
			}),
			roundTripped: `message root {
	optional group repeated_fields {
		repeated group groups {
			required binary a (STRING);
			required int32 b (INT(32,true));
		}
		repeated int32 ints (INT(32,true));
		repeated binary strings (STRING);
	}
}`,
		},
		{
			name: "variants",
			schema: parquet.NewSchema("root", parquet.Group{
				"variants": parquet.Optional(parquet.Group{
					"shredded": parquet.Group{
						"bool":    parquet.Optional(shreddedVariant(parquet.Leaf(parquet.BooleanType))),
						"date":    parquet.Optional(shreddedVariant(parquet.Date())),
						"decimal": parquet.Optional(shreddedVariant(parquet.Decimal(5, 9, parquet.Int32Type))),
						"double":  parquet.Optional(shreddedVariant(parquet.Leaf(parquet.DoubleType))),
						"float":   parquet.Optional(shreddedVariant(parquet.Leaf(parquet.FloatType))),
						"group": parquet.Optional(shreddedVariant(parquet.Group{
							"extra": parquet.List(parquet.Group{
								"name": parquet.String(),
								"num":  parquet.Leaf(parquet.Int64Type),
							}),
							"id":   parquet.String(),
							"tags": parquet.List(parquet.String()),
						})),
						"int8":      parquet.Optional(shreddedVariant(parquet.Int(8))),
						"int16":     parquet.Optional(shreddedVariant(parquet.Int(16))),
						"int32":     parquet.Optional(shreddedVariant(parquet.Int(32))),
						"int64":     parquet.Optional(shreddedVariant(parquet.Int(64))),
						"list":      parquet.Optional(shreddedVariant(parquet.List(parquet.String()))),
						"string":    parquet.Optional(shreddedVariant(parquet.String())),
						"time":      parquet.Optional(shreddedVariant(parquet.Time(parquet.Microsecond))),
						"timestamp": parquet.Optional(shreddedVariant(parquet.Timestamp(parquet.Microsecond))),
						"uuid":      parquet.Optional(shreddedVariant(parquet.UUID())),
					},
					"unshredded": parquet.Optional(parquet.Variant()),
					// TODO: Also include shredded variants when they are implemented
				}),
			}),
			roundTripped: `message root {
	optional group variants {
		required group shredded {
			optional group bool (VARIANT) {
				required binary metadata;
				optional binary value;
				optional boolean typed_value;
			}
			optional group date (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int32 typed_value (DATE);
			}
			optional group decimal (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int32 typed_value (DECIMAL(9,5));
			}
			optional group double (VARIANT) {
				required binary metadata;
				optional binary value;
				optional double typed_value;
			}
			optional group float (VARIANT) {
				required binary metadata;
				optional binary value;
				optional float typed_value;
			}
			optional group group (VARIANT) {
				required binary metadata;
				optional binary value;
				optional group typed_value {
					required group extra {
						optional binary value;
						optional group typed_value (LIST) {
							repeated group list {
								required group element {
									optional binary value;
									optional group typed_value {
										required group name {
											optional binary value;
											optional binary typed_value (STRING);
										}
										required group num {
											optional binary value;
											optional int64 typed_value (INT(64,true));
										}
									}
								}
							}
						}
					}
					required group id {
						optional binary value;
						optional binary typed_value (STRING);
					}
					required group tags {
						optional binary value;
						optional group typed_value (LIST) {
							repeated group list {
								required group element {
									optional binary value;
									optional binary typed_value (STRING);
								}
							}
						}
					}
				}
			}
			optional group int16 (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int32 typed_value (INT(16,true));
			}
			optional group int32 (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int32 typed_value (INT(32,true));
			}
			optional group int64 (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int64 typed_value (INT(64,true));
			}
			optional group int8 (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int32 typed_value (INT(8,true));
			}
			optional group list (VARIANT) {
				required binary metadata;
				optional binary value;
				optional group typed_value (LIST) {
					repeated group list {
						required group element {
							optional binary value;
							optional binary typed_value (STRING);
						}
					}
				}
			}
			optional group string (VARIANT) {
				required binary metadata;
				optional binary value;
				optional binary typed_value (STRING);
			}
			optional group time (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int64 typed_value (TIME(isAdjustedToUTC=true,unit=MICROS));
			}
			optional group timestamp (VARIANT) {
				required binary metadata;
				optional binary value;
				optional int64 typed_value (TIMESTAMP(isAdjustedToUTC=true,unit=MICROS));
			}
			optional group uuid (VARIANT) {
				required binary metadata;
				optional binary value;
				optional fixed_len_byte_array(16) typed_value (UUID);
			}
		}
		optional group unshredded (VARIANT) {
			required binary metadata;
			required binary value;
		}
	}
}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Write schema to file.
			var fileContents bytes.Buffer
			writer := parquet.NewGenericWriter[any](&fileContents, &parquet.WriterConfig{Schema: test.schema})
			// We need at least one row in the file, so synthesize a single row that is empty
			// with zero values for any required columns.
			row := make([]parquet.Value, len(test.schema.Columns()))
			for i, columnPath := range test.schema.Columns() {
				leaf, ok := test.schema.Lookup(columnPath...)
				if !ok {
					t.Fatalf("failed to look up path %q in schema", test.schema.Columns()[i])
				}
				if leaf.MaxDefinitionLevel > 0 {
					// optional
					row[i] = parquet.NullValue().Level(0, 0, i)
				} else {
					// required, so we need a value of the right type
					switch leaf.Node.Type().Kind() {
					case parquet.Boolean:
						row[i] = parquet.BooleanValue(false)
					case parquet.Int32:
						row[i] = parquet.Int32Value(0)
					case parquet.Int64:
						row[i] = parquet.Int64Value(0)
					case parquet.Int96:
						row[i] = parquet.Int96Value([3]uint32{0, 0, 0})
					case parquet.Float:
						row[i] = parquet.FloatValue(0)
					case parquet.Double:
						row[i] = parquet.DoubleValue(0)
					case parquet.ByteArray:
						row[i] = parquet.ByteArrayValue([]byte{})
					case parquet.FixedLenByteArray:
						row[i] = parquet.FixedLenByteArrayValue(make([]byte, leaf.Node.Type().Length()))
					}
				}
			}
			if _, err := writer.WriteRows([]parquet.Row{row}); err != nil {
				t.Fatalf("failed to write rows: %v", err)
			}
			if err := writer.Close(); err != nil {
				t.Fatalf("failed to close writer: %v", err)
			}

			// Read it back and make sure everything looks right.
			file, err := parquet.OpenFile(bytes.NewReader(fileContents.Bytes()), int64(fileContents.Len()))
			if err != nil {
				t.Fatalf("failed to open file: %v", err)
			}
			if s := file.Schema().String(); s != test.roundTripped {
				t.Errorf("\nexpected:\n\n%s\n\nfound:\n\n%s\n", test.roundTripped, s)
			}
		})
	}
}

func TestSchemaOfOptions(t *testing.T) {
	tests := []struct {
		name     string
		value    any
		expected any
		options  []parquet.SchemaOption
	}{
		{
			name: "noop",
			value: new(struct {
				A string
				B struct {
					C string
				}
			}),
			expected: new(struct {
				A string
				B struct {
					C string
				}
			}),
		},
		{
			name: "nested", // Change name, encoding, compression, and drop columns of nested struct
			value: new(struct {
				A string
				B struct {
					C string `parquet:",snappy,dict"`
					D string
				}
			}),
			options: []parquet.SchemaOption{
				parquet.StructTag(`parquet:"C2,zstd,dict"`, "B", "C"),
				parquet.StructTag(`parquet:"-"`, "B", "D"),
			},
			expected: new(struct {
				A string
				B struct {
					C2 string `parquet:",zstd,dict"`
				}
			}),
		},
		{
			name: "embedded", // Change name, encoding, compression, and drop of embedded field
			value: func() any {
				type Embedded struct {
					A string
					B string
				}
				return new(struct {
					Embedded
				})
			}(),
			options: []parquet.SchemaOption{
				parquet.StructTag(`parquet:"A2,snappy,dict"`, "A"),
				parquet.StructTag(`parquet:"-"`, "B"),
			},
			expected: func() any {
				type Embedded struct {
					A2 string `parquet:",snappy,dict"`
				}
				return new(struct {
					Embedded
				})
			}(),
		},
		{
			name: "nested map", // Change name, encoding, compression, and drop of nested map
			value: func() any {
				return new(struct {
					A map[string]struct {
						B string `parquet:",snappy"`
						C string
					}
				})
			}(),
			options: []parquet.SchemaOption{
				parquet.StructTag(`parquet:"B2,zstd,dict"`, "A", "key_value", "value", "B"),
				parquet.StructTag(`parquet:"-"`, "A", "key_value", "value", "C"),
			},
			expected: func() any {
				return new(struct {
					A map[string]struct {
						B2 string `parquet:",zstd,dict"`
					}
				})
			}(),
		},
		{
			name: "nested slice", // Change name, encoding, compression, and drop within nested slice (non-LIST)
			value: func() any {
				return new(struct {
					A []struct {
						B string `parquet:",snappy"`
						C string
					}
				})
			}(),
			options: []parquet.SchemaOption{
				parquet.StructTag(`parquet:"B2,zstd,dict"`, "A", "B"),
				parquet.StructTag(`parquet:"-"`, "A", "C"),
			},
			expected: func() any {
				return new(struct {
					A []struct {
						B2 string `parquet:",zstd,dict"`
					}
				})
			}(),
		},
		{
			name: "nested list", // Change name, encoding, compression, and drop within nested LIST
			value: func() any {
				return new(struct {
					A []struct {
						B string `parquet:",snappy"`
						C string
					} `parquet:",list"`
				})
			}(),
			options: []parquet.SchemaOption{
				parquet.StructTag(`parquet:"B2,zstd,dict"`, "A", "list", "element", "B"),
				parquet.StructTag(`parquet:"-"`, "A", "list", "element", "C"),
			},
			expected: func() any {
				return new(struct {
					A []struct {
						B2 string `parquet:",zstd,dict"`
					} `parquet:",list"`
				})
			}(),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := parquet.SchemaOf(test.expected)
			got := parquet.SchemaOf(test.value, test.options...)

			if !identicalNodes(want, got) {
				t.Errorf("schema not identical want: %v got: %v", want, got)
			}
		})
	}
}

// identicalNodes is like EqualNodes but also checks field order, encoding, and compression.
func identicalNodes(node1, node2 parquet.Node) bool {
	if node1.Leaf() {
		return node2.Leaf() && leafNodesAreIdentical(node1, node2)
	} else {
		return !node2.Leaf() && groupNodesAreIdentical(node1, node2)
	}
}

func leafNodesAreIdentical(node1, node2 parquet.Node) bool {
	if node1.ID() != node2.ID() {
		return false
	}

	if !parquet.EqualTypes(node1.Type(), node2.Type()) {
		return false
	}

	// Leaf nodes must have the same final type.
	if node1.GoType() != node2.GoType() {
		return false
	}

	repetitionsAreEqual := node1.Optional() == node2.Optional() && node1.Repeated() == node2.Repeated()
	if !repetitionsAreEqual {
		return false
	}

	enc1 := node1.Encoding()
	enc2 := node2.Encoding()
	if (enc1 != nil) != (enc2 != nil) {
		return false
	}
	if enc1 != nil && enc2 != nil && enc1.String() != enc2.String() {
		return false
	}

	comp1 := node1.Compression()
	comp2 := node2.Compression()
	if (comp1 != nil) != (comp2 != nil) {
		return false
	}
	if comp1 != nil && comp2 != nil && comp1.String() != comp2.String() {
		return false
	}

	return true
}

func groupNodesAreIdentical(node1, node2 parquet.Node) bool {
	if node1.ID() != node2.ID() {
		return false
	}
	fields1 := node1.Fields()
	fields2 := node2.Fields()
	if len(fields1) != len(fields2) {
		return false
	}
	repetitionsAreEqual := node1.Optional() == node2.Optional() && node1.Repeated() == node2.Repeated()
	if !repetitionsAreEqual {
		return false
	}
	if !fieldsAreEqual(fields1, fields2, identicalNodes) {
		return false
	}

	// TODO - Check for equivalent but not exact go type?
	// For testing, a different go type might be present for structs.
	/*if node1.GoType() != node2.GoType() {
		return false
	}*/

	equalLogicalTypes := reflect.DeepEqual(node1.Type().LogicalType(), node2.Type().LogicalType())
	return equalLogicalTypes
}

func fieldsAreEqual(fields1, fields2 []parquet.Field, equal func(parquet.Node, parquet.Node) bool) bool {
	if len(fields1) != len(fields2) {
		return false
	}
	for i := range fields1 {
		if fields1[i].Name() != fields2[i].Name() {
			return false
		}
	}
	for i := range fields1 {
		if !equal(fields1[i], fields2[i]) {
			return false
		}
	}
	return true
}

func TestSchemaInteroperability(t *testing.T) {
	// All of these types generate the same parquet/leaf structure
	// with one column named A. This test verifies that the schemas
	// and structs can be used interchangeably when reading and writing
	// using the generic reader and writer.
	type One struct {
		A int `parquet:",snappy"`
	}
	type Two struct {
		A int `parquet:",gzip"`
		B int `parquet:"-"`
	}
	type Three struct {
		B int `parquet:"A"`
	}
	type Four struct {
		C int
		D int
	}

	var (
		s1      = parquet.SchemaOf(&One{})
		s2      = parquet.SchemaOf(&Two{})
		s3      = parquet.SchemaOf(&Three{})
		tag1    = parquet.StructTag(`parquet:"A"`, "C")
		tag2    = parquet.StructTag(`parquet:"-"`, "D")
		s4      = parquet.SchemaOf(&Four{}, tag1, tag2)
		schemas = []*parquet.Schema{s1, s2, s3, s4}
	)

	t.Run("T=One", func(t *testing.T) {
		t.Run("Schema=nil", func(t *testing.T) {
			roundtripTester[One]{}.test(t, One{A: 1})
		})
		for _, schema := range schemas {
			t.Run("Schema="+schema.Name(), func(t *testing.T) {
				roundtripTester[One]{}.test(t, One{A: 1}, schema)
			})
		}
	})

	t.Run("T=Two", func(t *testing.T) {
		t.Run("Schema=nil", func(t *testing.T) {
			roundtripTester[Two]{}.test(t, Two{A: 1})
		})
		for _, schema := range schemas {
			t.Run("Schema="+schema.Name(), func(t *testing.T) {
				roundtripTester[Two]{}.test(t, Two{A: 1}, schema)
			})
		}
	})
	t.Run("T=Three", func(t *testing.T) {
		t.Run("Schema=nil", func(t *testing.T) {
			roundtripTester[Three]{}.test(t, Three{B: 1})
		})
		for _, schema := range schemas {
			t.Run("Schema="+schema.Name(), func(t *testing.T) {
				roundtripTester[Three]{}.test(t, Three{B: 1}, schema)
			})
		}
	})
	t.Run("T=Four", func(t *testing.T) {
		t.Run("Schema=nil", func(t *testing.T) {
			roundtripTester[Four]{}.test(t, Four{C: 1}, tag1, tag2)
		})
		for _, schema := range schemas {
			t.Run("Schema="+schema.Name(), func(t *testing.T) {
				roundtripTester[Four]{}.test(t, Four{C: 1}, schema, tag1, tag2)
			})
		}
	})
}

type roundtripTester[T any] struct{}

func (_ roundtripTester[T]) test(t *testing.T, val T, options ...any) {
	buf := bytes.NewBuffer(nil)

	readerOptions := []parquet.ReaderOption{}
	writerOptions := []parquet.WriterOption{}
	for _, option := range options {
		if r, ok := option.(parquet.ReaderOption); ok {
			readerOptions = append(readerOptions, r)
		}
		if w, ok := option.(parquet.WriterOption); ok {
			writerOptions = append(writerOptions, w)
		}
	}

	w := parquet.NewGenericWriter[T](buf, writerOptions...)
	if _, err := w.Write([]T{val}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	rows := make([]T, 1)
	r := parquet.NewGenericReader[T](bytes.NewReader(buf.Bytes()), readerOptions...)
	n, err := r.Read(rows)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if n != 1 || len(rows) != 1 {
		t.Fatal("expected 1 row, got ", n)
	}
	if !reflect.DeepEqual(rows[0], val) {
		t.Fatal("expected ", val, " got ", rows[0])
	}
}

func TestSplitEncodingPointerRoundtrip(t *testing.T) {
	type Row struct {
		Value *float64 `parquet:"value,split"`
	}
	v := 3.14
	roundtripTester[Row]{}.test(t, Row{Value: &v})
}

func TestSplitEncodingNilPointerRoundtrip(t *testing.T) {
	type Row struct {
		Value *float64 `parquet:"value,split"`
	}
	roundtripTester[Row]{}.test(t, Row{Value: nil})
}

func TestReconstructAfterError(t *testing.T) {
	// Keep released scratch buffers available to the next call.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	type payload struct {
		N int
	}
	type mapValue struct {
		A string
		B payload `parquet:",json"`
	}
	type element struct {
		K string
		A string
		B payload `parquet:",json"`
	}

	for _, test := range []struct {
		name  string
		value any
	}{
		{"map", new(struct{ M map[string]mapValue })},
		{"map with list", new(struct {
			M map[string]struct {
				A []string `parquet:",list"`
				B payload  `parquet:",json"`
			}
		})},
		{"repeated", new(struct{ M []element })},
		{"list", new(struct {
			M []element `parquet:",list"`
		})},
	} {
		for _, required := range []bool{false, true} {
			name := "repeated"
			if required {
				name = "required"
			}
			t.Run(test.name+"/"+name, func(t *testing.T) {
				schema := parquet.SchemaOf(test.value)
				if test.name == "map with list" {
					var data bytes.Buffer
					if err := parquet.NewWriter(&data, schema).Close(); err != nil {
						t.Fatal(err)
					}
					file, err := parquet.OpenFile(bytes.NewReader(data.Bytes()), int64(data.Len()))
					if err != nil {
						t.Fatal(err)
					}
					schema = file.Schema()
				}
				badRow := parquet.Row{
					parquet.ByteArrayValue([]byte("key")).Level(0, 1, 0),
					parquet.ByteArrayValue([]byte("rejected-data")).Level(0, 1, 1),
					parquet.ByteArrayValue([]byte("{")).Level(0, 1, 2),
				}
				row := parquet.Row{parquet.ByteArrayValue([]byte("current")).Level(0, 0, 0)}

				// The race build can discard sync.Pool entries on Put.
				for range 10 {
					if err := schema.Reconstruct(test.value, badRow); err == nil || !strings.Contains(err.Error(), "unexpected end of JSON input") {
						t.Fatalf("expected invalid JSON error, got %v", err)
					}
					if required {
						var result struct{ K, Z string }
						err := parquet.SchemaOf(result).Reconstruct(&result, row)
						if err == nil || !strings.Contains(err.Error(), "no values found in parquet row for column 1") {
							t.Errorf("missing required column: got result %+v, error %v", result, err)
						}
						if result.K != "current" || result.Z != "" {
							t.Errorf("values carried over after error: %+v", result)
						}
					} else {
						var result struct {
							K string
							Z []string
						}
						err := parquet.SchemaOf(result).Reconstruct(&result, row)
						if err != nil || result.K != "current" || len(result.Z) != 0 {
							t.Errorf("values carried over after error: result %+v, error %v", result, err)
						}
					}
				}
			})
		}
	}
}

func TestReconstructMapKeyError(t *testing.T) {
	type payload struct{ N int }
	type key struct {
		Name string
		Data payload `parquet:",json"`
	}
	type record struct {
		M map[key][]string `parquet-value:",list"`
	}
	schema := parquet.SchemaOf(record{})
	var output record
	row := parquet.Row{
		parquet.ByteArrayValue([]byte("one")).Level(0, 1, 0),
		parquet.ByteArrayValue([]byte("bad")).Level(1, 1, 0),
		parquet.ByteArrayValue([]byte(`{"N":1}`)).Level(0, 1, 1),
		parquet.ByteArrayValue([]byte(`{`)).Level(1, 1, 1),
		parquet.ByteArrayValue([]byte("kept")).Level(0, 2, 2),
		parquet.ByteArrayValue([]byte("rejected")).Level(1, 2, 2),
	}
	if err := schema.Reconstruct(&output, row); err == nil || !strings.Contains(err.Error(), "unexpected end of JSON input") {
		t.Fatalf("expected invalid JSON key error, got %v", err)
	}
	want := record{M: map[key][]string{{Name: "one", Data: payload{N: 1}}: {"kept"}}}
	if !reflect.DeepEqual(output, want) {
		t.Fatalf("got %#v, want %#v", output, want)
	}
	retained := output
	row = parquet.Row{
		parquet.ByteArrayValue([]byte("two")).Level(0, 1, 0),
		parquet.ByteArrayValue([]byte(`{}`)).Level(0, 1, 1),
		parquet.NullValue().Level(0, 1, 2),
	}
	if err := schema.Reconstruct(&output, row); err != nil {
		t.Fatal(err)
	}
	if want := (record{M: map[key][]string{{Name: "two"}: {}}}); !reflect.DeepEqual(output, want) {
		t.Errorf("got %#v, want %#v", output, want)
	}
	if !reflect.DeepEqual(retained, want) {
		t.Errorf("changed retained map: got %#v, want %#v", retained, want)
	}
}

func TestPointerFieldsWithEncodingAndLogicalTypeTags(t *testing.T) {
	type Row struct {
		Int32  *int32     `parquet:"int32,delta"`
		Int64  *int64     `parquet:"int64,optional,delta"`
		Uint64 *uint64    `parquet:"uint64,delta"`
		String *string    `parquet:"string,delta"`
		Bytes  *[4]byte   `parquet:"bytes,delta"`
		Time   *time.Time `parquet:"time,delta"`
		Enum   *string    `parquet:"enum,enum"`
		UUID   *string    `parquet:"uuid,uuid"`
		UUID16 *[16]byte  `parquet:"uuid16,uuid"`
	}

	rows := make([]Row, 100)
	for i := range rows {
		if i%3 == 0 {
			continue // all fields are null
		}
		rows[i] = Row{
			Int32:  new(int32(i - 50)),
			Int64:  new(int64(i) << 40),
			Uint64: new(math.MaxUint64 - uint64(i)),
			String: new(fmt.Sprintf("string-%d", i)),
			Bytes:  &[4]byte{1, 2, 3, byte(i)},
			Time:   new(time.Unix(int64(i), 0).UTC()),
			Enum:   new([]string{"A", "B"}[i%2]),
			UUID:   new(fmt.Sprintf("a65b576d-9299-4769-9d93-04be0583f0%02d", i)),
			UUID16: &[16]byte{15: byte(i)},
		}
	}

	schema := parquet.SchemaOf(Row{})
	for name, want := range map[string]encoding.Encoding{
		"int32":  &parquet.DeltaBinaryPacked,
		"int64":  &parquet.DeltaBinaryPacked,
		"uint64": &parquet.DeltaBinaryPacked,
		"string": &parquet.DeltaByteArray,
		"bytes":  &parquet.DeltaByteArray,
		"time":   &parquet.DeltaBinaryPacked,
	} {
		column, _ := schema.Lookup(name)
		if got := column.Node.Encoding(); got != want {
			t.Errorf("encoding of %s: want=%v got=%v", name, want, got)
		}
	}

	writers := map[string]func(io.Writer) error{
		"GenericWriter": func(output io.Writer) error {
			return parquet.Write(output, rows)
		},
		"Writer": func(output io.Writer) error {
			w := parquet.NewWriter(output)
			for i := range rows {
				if err := w.Write(&rows[i]); err != nil {
					return err
				}
			}
			return w.Close()
		},
	}
	for name, write := range writers {
		t.Run(name, func(t *testing.T) {
			buffer := new(bytes.Buffer)
			if err := write(buffer); err != nil {
				t.Fatal(err)
			}
			got, err := parquet.Read[Row](bytes.NewReader(buffer.Bytes()), int64(buffer.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, rows) {
				t.Errorf("rows mismatch:\nwant: %+v\ngot:  %+v", rows, got)
			}
		})
	}
}
