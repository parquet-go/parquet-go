package thrift_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
)

// These tests exercise the decode-target reuse semantics documented on
// Unmarshal: when decoding into a value that already holds data from a
// previous decode, pointer fields absent from the input are set to nil, and
// reused pointees are zeroed before decoding so no stale fields leak through.

func mustMarshal(t *testing.T, p thrift.Protocol, v any) []byte {
	t.Helper()
	b, err := thrift.Marshal(p, v)
	if err != nil {
		t.Fatal("marshal:", err)
	}
	return b
}

func mustUnmarshal(t *testing.T, p thrift.Protocol, b []byte, v any) {
	t.Helper()
	if err := thrift.Unmarshal(p, b, v); err != nil {
		t.Fatal("unmarshal:", err)
	}
}

type reuseInner struct {
	A int64  `thrift:"1,optional"`
	B string `thrift:"2,optional"`
}

type reuseOuter struct {
	Name  string      `thrift:"1"`
	Inner *reuseInner `thrift:"2,optional"`
	Count *int64      `thrift:"3,optional"`
}

func TestUnmarshalReuseNilsUnseenPointers(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			count := int64(42)
			first := mustMarshal(t, p.proto, &reuseOuter{
				Name:  "first",
				Inner: &reuseInner{A: 1, B: "one"},
				Count: &count,
			})
			second := mustMarshal(t, p.proto, &reuseOuter{Name: "second"})

			v := new(reuseOuter)
			mustUnmarshal(t, p.proto, first, v)
			if v.Inner == nil || v.Count == nil {
				t.Fatalf("first decode did not populate pointer fields: %+v", v)
			}

			mustUnmarshal(t, p.proto, second, v)
			if v.Name != "second" {
				t.Errorf("Name = %q, want %q", v.Name, "second")
			}
			if v.Inner != nil {
				t.Errorf("Inner = %+v, want nil after decoding input without field 2", v.Inner)
			}
			if v.Count != nil {
				t.Errorf("Count = %d, want nil after decoding input without field 3", *v.Count)
			}
		})
	}
}

func TestUnmarshalReuseZeroesPointee(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			first := mustMarshal(t, p.proto, &reuseOuter{
				Name:  "first",
				Inner: &reuseInner{A: 1, B: "one"},
			})
			// Second input sets Inner.A but not Inner.B.
			second := mustMarshal(t, p.proto, &reuseOuter{
				Name:  "second",
				Inner: &reuseInner{A: 2},
			})

			v := new(reuseOuter)
			mustUnmarshal(t, p.proto, first, v)
			firstInner := v.Inner

			mustUnmarshal(t, p.proto, second, v)
			if v.Inner != firstInner {
				t.Error("Inner pointer was reallocated instead of reused")
			}
			if v.Inner.A != 2 {
				t.Errorf("Inner.A = %d, want 2", v.Inner.A)
			}
			if v.Inner.B != "" {
				t.Errorf("Inner.B = %q, want empty: stale value leaked from previous decode", v.Inner.B)
			}
		})
	}
}

// TestUnmarshalReuseTypeMismatchedField checks the non-strict handling of
// fields whose wire type does not match the target: the value must be
// consumed (keeping the stream aligned) and the field left untouched, in
// particular pointer fields populated by a previous decode must be niled
// exactly as if the field were absent from the input.
func TestUnmarshalReuseTypeMismatchedField(t *testing.T) {
	// Same field IDs as reuseOuter but with different wire types.
	type mismatchedOuter struct {
		Name  string `thrift:"1"`
		Inner int32  `thrift:"2,optional"` // STRUCT expected, I32 sent
		Count string `thrift:"3,optional"` // I64 expected, BINARY sent
	}

	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			count := int64(42)
			first := mustMarshal(t, p.proto, &reuseOuter{
				Name:  "first",
				Inner: &reuseInner{A: 1, B: "one"},
				Count: &count,
			})
			second := mustMarshal(t, p.proto, &mismatchedOuter{
				Name:  "second",
				Inner: 7,
				Count: "not an integer",
			})

			v := new(reuseOuter)
			mustUnmarshal(t, p.proto, first, v)
			mustUnmarshal(t, p.proto, second, v)
			if v.Name != "second" {
				t.Errorf("Name = %q, want %q (stream desynchronized?)", v.Name, "second")
			}
			if v.Inner != nil {
				t.Errorf("Inner = %+v, want nil: stale pointer survived a type-mismatched field", v.Inner)
			}
			if v.Count != nil {
				t.Errorf("Count = %d, want nil: stale pointer survived a type-mismatched field", *v.Count)
			}
		})
	}
}

// TestUnmarshalRequiredTypeMismatch checks that a required field whose wire
// type does not match is reported as missing rather than silently accepted
// with a zero value.
func TestUnmarshalRequiredTypeMismatch(t *testing.T) {
	type point struct {
		X float64 `thrift:"1,required"`
		Y float64 `thrift:"2,required"`
	}
	type mismatchedPoint struct {
		X string  `thrift:"1"` // DOUBLE expected, BINARY sent
		Y float64 `thrift:"2"`
	}

	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			b := mustMarshal(t, p.proto, &mismatchedPoint{X: "oops", Y: 2})
			err := thrift.Unmarshal(p.proto, b, new(point))
			missing := new(thrift.MissingField)
			if !errors.As(err, &missing) {
				t.Fatalf("expected MissingField error, got %v", err)
			}
			if missing.Field.ID != 1 {
				t.Errorf("missing field ID = %d, want 1", missing.Field.ID)
			}
		})
	}
}

// TestUnmarshalContainerElementTypeMismatch checks the non-strict handling
// of containers whose element wire type does not match the target: the
// elements must still be consumed so that fields following the container
// decode correctly. Without the skip, the binary protocol fails with
// trailing bytes and the compact protocol silently misparses the next
// field.
func TestUnmarshalContainerElementTypeMismatch(t *testing.T) {
	type source struct {
		List  []string             `thrift:"1"`
		Slice thrift.Slice[string] `thrift:"2"`
		Map   map[string]string    `thrift:"3"`
		Set   map[string]struct{}  `thrift:"4"`
		After int64                `thrift:"5"`
	}
	type target struct {
		List  []int64             `thrift:"1"`
		Slice thrift.Slice[int64] `thrift:"2"`
		Map   map[int64]int64     `thrift:"3"`
		Set   map[int64]struct{}  `thrift:"4"`
		After int64               `thrift:"5"`
	}

	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			b := mustMarshal(t, p.proto, &source{
				List:  []string{"a", "bc"},
				Slice: thrift.Slice[string]{"def"},
				Map:   map[string]string{"key": "value"},
				Set:   map[string]struct{}{"member": {}},
				After: 42,
			})
			v := new(target)
			mustUnmarshal(t, p.proto, b, v)
			if len(v.List) != 0 || len(v.Slice) != 0 || len(v.Map) != 0 || len(v.Set) != 0 {
				t.Errorf("mismatched containers should decode empty, got %+v", v)
			}
			if v.After != 42 {
				t.Errorf("After = %d, want 42 (stream desynchronized by a mismatched container)", v.After)
			}
		})
	}
}

// TestUnmarshalSkipsUnknownBinaryField checks that skipping an unknown
// string/binary field advances the reader correctly, so that known fields
// following it still decode. This exercises the Discard path of the
// bytes-backed readers, whose Reader() method returns a positionless view.
func TestUnmarshalSkipsUnknownBinaryField(t *testing.T) {
	type withString struct {
		S string `thrift:"1"`
		B int64  `thrift:"2"`
	}
	type withoutString struct {
		B int64 `thrift:"2"`
	}

	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			b := mustMarshal(t, p.proto, &withString{S: "skip me entirely", B: 42})
			v := new(withoutString)
			mustUnmarshal(t, p.proto, b, v)
			if v.B != 42 {
				t.Errorf("B = %d, want 42 (unknown binary field was not skipped correctly)", v.B)
			}
		})
	}
}

// sparseIDs has a field ID span (1..100) wider than one 64-bit bitmap word
// while declaring only two fields, exercising the sparse sizing of the seen
// and required bitmaps in the struct decoder.
type sparseIDs struct {
	First int64 `thrift:"1,required"`
	Last  int64 `thrift:"100,required"`
}

type sparseIDsPartial struct {
	First int64 `thrift:"1"`
}

func TestUnmarshalSparseFieldIDs(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			b := mustMarshal(t, p.proto, &sparseIDs{First: 1, Last: 100})
			v := new(sparseIDs)
			mustUnmarshal(t, p.proto, b, v)
			if v.First != 1 || v.Last != 100 {
				t.Errorf("got %+v, want {First:1 Last:100}", v)
			}

			// Input missing required field 100 must be rejected, which
			// requires the required bitmap to cover the full ID span.
			partial := mustMarshal(t, p.proto, &sparseIDsPartial{First: 1})
			err := thrift.Unmarshal(p.proto, partial, new(sparseIDs))
			missing := new(thrift.MissingField)
			if !errors.As(err, &missing) {
				t.Fatalf("expected MissingField error, got %v", err)
			}
			if missing.Field.ID != 100 {
				t.Errorf("missing field ID = %d, want 100", missing.Field.ID)
			}
		})
	}
}

type reuseNested struct {
	Ptr      *int64                   `thrift:"1,optional"`
	Union    Union                    `thrift:"2,optional"`
	Next     *reuseNested             `thrift:"3,optional"`
	Count    int64                    `thrift:"4,optional"`
	Embedded struct{ *ReuseEmbedded } `thrift:"5,optional"`
	Private  struct{ *reuseInner }    `thrift:"6,optional"`
	Untagged *int64
}

func TestUnmarshalReuseNested(t *testing.T) {
	type middle struct {
		Child reuseNested `thrift:"1,optional"`
	}
	type outer struct {
		Child middle `thrift:"1,optional"`
	}
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			first := mustMarshal(t, p.proto, outer{Child: middle{Child: reuseNested{
				Ptr:      new(int64(42)),
				Union:    Union{Value: &UnionInt{V: 7}},
				Next:     &reuseNested{Ptr: new(int64(9))},
				Count:    12,
				Embedded: struct{ *ReuseEmbedded }{&ReuseEmbedded{A: 9}},
				Private:  struct{ *reuseInner }{&reuseInner{A: 3}},
			}}})
			for _, second := range []any{
				struct{}{}, // outer Child absent
				struct {
					Child struct{} `thrift:"1"`
				}{}, // inner Child absent
				struct {
					Child int64 `thrift:"1"`
				}{Child: 1}, // mismatched outer Child
			} {
				untagged := new(int64(99))
				dst := outer{Child: middle{Child: reuseNested{
					Private:  struct{ *reuseInner }{new(reuseInner)},
					Untagged: untagged,
				}}}
				mustUnmarshal(t, p.proto, first, &dst)
				if err := thrift.Unmarshal(p.proto, first[:len(first)-1], &dst); err == nil {
					t.Fatal("truncated struct decoded without error")
				}
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, second), &dst)
				if c := dst.Child.Child; c.Ptr != nil || c.Union.Value != nil || c.Next != nil || c.Embedded.ReuseEmbedded != nil || c.Private.reuseInner != nil {
					t.Errorf("absent nested field retained pointer or union state: %+v", c)
				}
				if dst.Child.Child.Count != 12 {
					t.Error("absent nested field changed non-pointer state")
				}
				if dst.Child.Child.Untagged != untagged {
					t.Error("absent nested field cleared untagged pointer")
				}
			}

			// A present nested field must retain in-place pointer and union
			// reuse, including recursive pointer types.
			dst := outer{Child: middle{Child: reuseNested{
				Private: struct{ *reuseInner }{new(reuseInner)},
			}}}
			mustUnmarshal(t, p.proto, first, &dst)
			ptr, member, next := dst.Child.Child.Ptr, dst.Child.Child.Union.Value, dst.Child.Child.Next
			mustUnmarshal(t, p.proto, first, &dst)
			if c := dst.Child.Child; c.Ptr != ptr || c.Union.Value != member || c.Next != next {
				t.Error("present nested field did not reuse pointer or union allocations")
			}

			// Reused slice elements must also clear absent nested value structs.
			type listHolder struct {
				Items thrift.Slice[middle] `thrift:"1"`
			}
			var holder listHolder
			listFirst := mustMarshal(t, p.proto, listHolder{Items: thrift.Slice[middle]{{Child: reuseNested{
				Ptr:   new(int64(42)),
				Union: Union{Value: &UnionInt{V: 7}},
			}}}})
			listSecond := mustMarshal(t, p.proto, struct {
				Items thrift.Slice[struct{}] `thrift:"1"`
			}{Items: thrift.Slice[struct{}]{{}}})
			mustUnmarshal(t, p.proto, listFirst, &holder)
			mustUnmarshal(t, p.proto, listSecond, &holder)
			if len(holder.Items) != 1 || holder.Items[0].Child.Ptr != nil || holder.Items[0].Child.Union.Value != nil {
				t.Errorf("absent nested field retained pointer or union state in reused slice element: %+v", holder.Items)
			}

			// Missing required field errors must not clear state prematurely,
			// and a subsequent valid decode must still clear absent nested state.
			type required struct {
				Child middle `thrift:"1"`
				Count int64  `thrift:"2,required"`
			}
			r := required{Child: dst.Child, Count: 1}
			prev := r.Child.Child.Ptr
			err := thrift.Unmarshal(p.proto, mustMarshal(t, p.proto, struct{}{}), &r)
			if !errors.As(err, new(*thrift.MissingField)) {
				t.Fatalf("missing required field: got %v", err)
			}
			if r.Child.Child.Ptr != prev {
				t.Error("missing required field cleared state before returning the error")
			}
			mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct {
				Count int64 `thrift:"2"`
			}{1}), &r)
			if r.Child.Child.Ptr != nil || r.Child.Child.Union.Value != nil {
				t.Error("absent nested field retained pointer or union state after error recovery")
			}
		})
	}
}

type ReuseEmbedded struct {
	A int64  `thrift:"1,optional"`
	P *int64 `thrift:"100,optional"`
}

type ReuseEmbeddedOuter struct {
	*ReuseEmbedded
	B bool `thrift:"200,writezero"`
}

type reuseNestedEmbedded struct {
	A int64  `thrift:"1,optional"`
	P *int64 `thrift:"2,optional"`
}

type reuseTreeBody struct {
	Branch reuseTreeNode `thrift:"1"`
	N      *int64        `thrift:"2"`
}

type reuseTreeNode struct {
	*reuseTreeBody
}

type reuseSharedLeaf struct {
	P *int64 `thrift:"1"`
}

type ReuseSharedRecord struct {
	Child reuseSharedLeaf `thrift:"1,optional"`
	Tag   int64           `thrift:"3,optional"`
}

func TestUnmarshalReuseEmbedded(t *testing.T) {
	type outer struct {
		*ReuseEmbeddedOuter
		After int64 `thrift:"256"`
	}
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			first := mustMarshal(t, p.proto, outer{
				ReuseEmbeddedOuter: &ReuseEmbeddedOuter{
					ReuseEmbedded: &ReuseEmbedded{A: 9, P: new(int64(42))},
					B:             true,
				},
				After: 5,
			})
			for _, tc := range []struct {
				name         string
				in           any
				outer, inner bool
			}{
				{"absent", struct{}{}, false, false},
				{"unknown", struct {
					X int64 `thrift:"2"`
				}{X: 1}, false, false},
				{"mismatched", struct {
					A string `thrift:"1"`
				}{A: "wrong"}, false, false},
				{"bool", struct {
					B bool `thrift:"200,writezero"`
				}{}, true, false},
				{"scalar", struct {
					A int64 `thrift:"1"`
				}{A: 3}, true, true},
				{"pointer", struct {
					P *int64 `thrift:"100"`
				}{P: new(int64(4))}, true, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var dst outer
					mustUnmarshal(t, p.proto, first, &dst)
					prev, inner := dst.ReuseEmbeddedOuter, dst.ReuseEmbedded
					ptr := inner.P
					mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, tc.in), &dst)
					if (dst.ReuseEmbeddedOuter != nil) != tc.outer {
						t.Fatalf("embedded outer pointer = %+v, want present %t", dst.ReuseEmbeddedOuter, tc.outer)
					}
					if tc.outer {
						if dst.ReuseEmbeddedOuter != prev {
							t.Error("present embedded outer pointer was reallocated")
						}
						if (dst.ReuseEmbedded != nil) != tc.inner {
							t.Fatalf("embedded inner pointer = %+v, want present %t", dst.ReuseEmbedded, tc.inner)
						}
						if tc.inner && dst.ReuseEmbedded != inner {
							t.Error("present embedded inner pointer was reallocated")
						}
						if tc.name == "pointer" && (dst.P != ptr || *ptr != 4) {
							t.Error("present promoted pointer was not decoded in place")
						}
					}
					if dst.After != 5 {
						t.Error("absent scalar field was reset")
					}
					mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct{}{}), &dst)
					mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct{}{}), &dst)
					if dst.ReuseEmbeddedOuter != nil {
						t.Error("absent embedded pointer was retained across repeated decodes")
					}
				})
			}

			t.Run("unexported", func(t *testing.T) {
				edst := struct{ *reuseNestedEmbedded }{new(reuseNestedEmbedded)}
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, reuseNestedEmbedded{A: 9, P: new(int64(42))}), &edst)
				if edst.A != 9 || edst.P == nil || *edst.P != 42 {
					t.Fatalf("first decode did not populate unexported embedding: %+v", edst.reuseNestedEmbedded)
				}
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct{}{}), &edst)
				if edst.reuseNestedEmbedded != nil {
					t.Errorf("absent embedded pointer was retained: %+v", edst.reuseNestedEmbedded)
				}
				// Reusing the target after the unexported embedding was nilled
				// must re-allocate it when a promoted field reappears.
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, reuseNestedEmbedded{A: 11, P: new(int64(12))}), &edst)
				if edst.reuseNestedEmbedded == nil || edst.A != 11 || edst.P == nil || *edst.P != 12 {
					t.Fatalf("re-decode into nilled unexported embedding failed: %+v", edst.reuseNestedEmbedded)
				}
				prev := edst.reuseNestedEmbedded
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, reuseNestedEmbedded{A: 13}), &edst)
				if edst.reuseNestedEmbedded != prev || edst.A != 13 || edst.P != nil {
					t.Errorf("reused unexported embedding = %+v, want same allocation with A=13 P=nil", edst.reuseNestedEmbedded)
				}
			})

			t.Run("recursive", func(t *testing.T) {
				n := reuseTreeNode{&reuseTreeBody{N: new(int64(3))}}
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct{}{}), &n)
				if n.reuseTreeBody != nil {
					t.Errorf("absent embedded pointer was retained on recursive type: %+v", n.reuseTreeBody)
				}
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct {
					N *int64 `thrift:"2"`
				}{new(int64(7))}), &n)
				if n.reuseTreeBody == nil || n.N == nil || *n.N != 7 {
					t.Fatalf("re-decode on recursive type failed: %+v", n.reuseTreeBody)
				}
				// Cyclic pointer graph in memory must terminate and preserve present fields.
				b := &reuseTreeBody{N: new(int64(3))}
				b.Branch.reuseTreeBody = b
				cn := reuseTreeNode{b}
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct {
					N *int64 `thrift:"2"`
				}{new(int64(5))}), &cn)
				if cn.reuseTreeBody != b || b.N == nil || *b.N != 5 || b.Branch.reuseTreeBody != nil {
					t.Errorf("absent embedded pointer was retained on cyclic graph: body=%p N=%v branch=%p", cn.reuseTreeBody, b.N, b.Branch.reuseTreeBody)
				}
			})

			t.Run("aliased", func(t *testing.T) {
				type sharedDst struct {
					*ReuseSharedRecord
					Live *ReuseSharedRecord `thrift:"2,optional"`
				}
				x := new(ReuseSharedRecord)
				d := sharedDst{ReuseSharedRecord: x, Live: x}
				wire := mustMarshal(t, p.proto, struct {
					Live *ReuseSharedRecord `thrift:"2,optional"`
				}{&ReuseSharedRecord{Child: reuseSharedLeaf{P: new(int64(42))}}})
				mustUnmarshal(t, p.proto, wire, &d)
				if d.ReuseSharedRecord != nil {
					t.Errorf("absent embedded pointer was retained when aliased: %+v", d.ReuseSharedRecord)
				}
				if d.Live != x || d.Live.Child.P == nil || *d.Live.Child.P != 42 {
					t.Errorf("detaching absent embedding corrupted present alias: Live.Child.P=%v same=%v", d.Live.Child.P, d.Live == x)
				}

				// When another promoted field keeps the embedding alive, an absent
				// promoted value-struct field must still clear its pointers.
				presentEmb := sharedDst{ReuseSharedRecord: &ReuseSharedRecord{
					Child: reuseSharedLeaf{P: new(int64(8))},
					Tag:   1,
				}}
				prev := presentEmb.ReuseSharedRecord
				mustUnmarshal(t, p.proto, mustMarshal(t, p.proto, struct {
					Tag int64 `thrift:"3"`
				}{Tag: 2}), &presentEmb)
				if presentEmb.ReuseSharedRecord != prev || presentEmb.Tag != 2 || presentEmb.Child.P != nil {
					t.Errorf("promoted absent nested field retained pointer: %+v", presentEmb.ReuseSharedRecord)
				}
			})
		})
	}
}

type reusePrivateID int64

func TestUnmarshalReuseEdgeCases(t *testing.T) {
	t.Run("customDecodeFuncCache", func(t *testing.T) {
		type legacyRecord struct {
			Local *int64 `thrift:"-"`
		}
		type envelope struct {
			Record legacyRecord `thrift:"1"`
			Child  reuseNested  `thrift:"2,optional"`
		}
		cache := thrift.DecodeFuncCache{
			reflect.TypeFor[legacyRecord](): func(r thrift.Reader, v reflect.Value, f thrift.Flags) error {
				_, err := r.ReadField()
				return err
			},
		}
		// Pre-populate a built-in struct decoder in the same cache to verify
		// reused DecodeFuncCache entries still build clear plans.
		_ = thrift.DecodeFuncFor[reuseNested](cache)
		dec := thrift.DecodeFuncFor[envelope](cache)

		for _, p := range protocols {
			data := mustMarshal(t, p.proto, struct {
				Record struct{} `thrift:"1,writezero"`
			}{})
			dst := envelope{Child: reuseNested{Ptr: new(int64(42))}}
			if err := dec(p.proto.NewReaderFromBytes(data), reflect.ValueOf(&dst).Elem(), thrift.Flags(p.proto.Features()<<8)); err != nil {
				t.Fatalf("%s: %v", p.name, err)
			}
			if dst.Child.Ptr != nil {
				t.Errorf("%s: absent nested field retained pointer with reused cache: %+v", p.name, dst.Child)
			}
		}
	})

	t.Run("unexportedAnonymousScalarPointer", func(t *testing.T) {
		type leafWithID struct {
			*reusePrivateID `thrift:"1,optional"`
			A               int64 `thrift:"2"`
		}
		type nestedLeaf struct {
			Child leafWithID `thrift:"1,optional"`
		}
		for _, p := range protocols {
			empty := mustMarshal(t, p.proto, struct{}{})
			var direct leafWithID
			mustUnmarshal(t, p.proto, empty, &direct)
			var nested nestedLeaf
			mustUnmarshal(t, p.proto, empty, &nested)

			id := reusePrivateID(7)
			populated := nestedLeaf{Child: leafWithID{reusePrivateID: &id}}
			mustUnmarshal(t, p.proto, empty, &populated)
			if populated.Child.reusePrivateID != nil {
				t.Errorf("%s: absent nested unexported scalar pointer was retained", p.name)
			}
		}
	})
}
