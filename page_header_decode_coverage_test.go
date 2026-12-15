package parquet

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// decodePageHeaderSkippedFields are thrift fields that decodePageHeader
// intentionally leaves at the zero value.
//
// DataPageHeader.Statistics and DataPageHeaderV2.Statistics are page-level
// statistics. FilePages never reads them, so decodePageHeader skips each
// Statistics struct instead of allocating it. Every field is listed on its
// own: a new field on format.Statistics, or a format.SizeStatistics value
// nested under it, is not covered by this list and fails
// TestDecodePageHeaderDecodesEveryField until the decoder handles it or the
// field is added here with a reason.
var decodePageHeaderSkippedFields = map[string]struct{}{
	"DataPageHeader.Statistics.Max":             {},
	"DataPageHeader.Statistics.Min":             {},
	"DataPageHeader.Statistics.NullCount":       {},
	"DataPageHeader.Statistics.DistinctCount":   {},
	"DataPageHeader.Statistics.MaxValue":        {},
	"DataPageHeader.Statistics.MinValue":        {},
	"DataPageHeader.Statistics.IsMaxValueExact": {},
	"DataPageHeader.Statistics.IsMinValueExact": {},
	"DataPageHeader.Statistics.NaNCount":        {},

	"DataPageHeaderV2.Statistics.Max":             {},
	"DataPageHeaderV2.Statistics.Min":             {},
	"DataPageHeaderV2.Statistics.NullCount":       {},
	"DataPageHeaderV2.Statistics.DistinctCount":   {},
	"DataPageHeaderV2.Statistics.MaxValue":        {},
	"DataPageHeaderV2.Statistics.MinValue":        {},
	"DataPageHeaderV2.Statistics.IsMaxValueExact": {},
	"DataPageHeaderV2.Statistics.IsMinValueExact": {},
	"DataPageHeaderV2.Statistics.NaNCount":        {},
}

// TestDecodePageHeaderDecodesEveryField builds a format.PageHeader by
// walking thrift struct tags, sets every field to a non-zero value, and
// checks that decodePageHeader reproduces it. The encoded bytes are also
// decoded with the reflection decoder (thrift.Unmarshal) so a mismatch is
// the hand-written decoder missing a field rather than a fixture the
// encoder never wrote.
//
// Nested structs reached from format.PageHeader (format.DataPageHeader,
// format.DataPageHeaderV2, format.DictionaryPageHeader,
// format.IndexPageHeader, format.Statistics, and any later struct such as
// format.SizeStatistics) are included by the same walk. A field that is
// not listed in decodePageHeaderSkippedFields fails this test by name.
func TestDecodePageHeaderDecodesEveryField(t *testing.T) {
	var original format.PageHeader
	seq := int64(1)
	populateThriftValue(t, reflect.ValueOf(&original).Elem(), "", &seq)

	raw := marshalCompactPageHeader(t, &original)

	var reflected format.PageHeader
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, raw, &reflected); err != nil {
		t.Fatalf("thrift.Unmarshal(PageHeader): %v", err)
	}

	var got format.PageHeader
	br := bufio.NewReader(bytes.NewReader(raw))
	if err := decodePageHeader(br, &got); err != nil {
		t.Fatalf("decodePageHeader: %v", err)
	}
	if _, err := br.ReadByte(); err != io.EOF {
		t.Fatalf("decodePageHeader left trailing bytes: err=%v", err)
	}

	seen := map[string]bool{}
	compareThriftValues(t, "", reflect.ValueOf(got), reflect.ValueOf(original), reflect.ValueOf(reflected), seen)
	for path := range decodePageHeaderSkippedFields {
		if !seen[path] {
			t.Errorf("decodePageHeaderSkippedFields lists %s, which is not a thrift field reached from format.PageHeader", path)
		}
	}
}

type thriftStructField struct {
	name  string
	index []int
}

func thriftStructFields(t reflect.Type) []thriftStructField {
	var out []thriftStructField
	var walk func(reflect.Type, []int)
	walk = func(t reflect.Type, index []int) {
		for i := range t.NumField() {
			f := t.Field(i)
			if f.PkgPath != "" && !f.Anonymous {
				continue
			}
			next := append(append([]int{}, index...), i)
			if f.Anonymous {
				ft := f.Type
				for ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if ft.Kind() == reflect.Struct {
					walk(ft, next)
					continue
				}
			}
			tag := f.Tag.Get("thrift")
			if tag == "" || strings.HasPrefix(tag, "-") {
				continue
			}
			out = append(out, thriftStructField{name: f.Name, index: next})
		}
	}
	walk(t, nil)
	return out
}

func isThriftNull(t reflect.Type) bool {
	if t.Kind() != reflect.Struct || t.PkgPath() != "github.com/parquet-go/parquet-go/encoding/thrift" {
		return false
	}
	if !strings.HasPrefix(t.Name(), "Null[") {
		return false
	}
	_, hasV := t.FieldByName("V")
	valid, hasValid := t.FieldByName("Valid")
	return hasV && hasValid && valid.Type.Kind() == reflect.Bool
}

func isEmptyThriftStruct(v reflect.Value) bool {
	if !v.IsValid() || v.Kind() != reflect.Struct || isThriftNull(v.Type()) {
		return false
	}
	return len(thriftStructFields(v.Type())) == 0
}

func joinThriftPath(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "." + name
}

func derefThrift(v reflect.Value, alloc bool) (reflect.Value, bool) {
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			if !alloc || !v.CanSet() {
				return reflect.Value{}, false
			}
			v.Set(reflect.New(v.Type().Elem()))
		}
		v = v.Elem()
	}
	return v, true
}

func thriftValueAt(root reflect.Value, index []int, alloc bool) (reflect.Value, bool) {
	v := root
	for _, i := range index {
		var ok bool
		v, ok = derefThrift(v, alloc)
		if !ok || v.Kind() != reflect.Struct {
			return reflect.Value{}, false
		}
		v = v.Field(i)
	}
	return v, true
}

func populateThriftValue(t *testing.T, v reflect.Value, path string, seq *int64) {
	t.Helper()
	if !v.IsValid() {
		t.Fatalf("%s: invalid value while populating thrift fixture", path)
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			if !v.CanSet() {
				t.Fatalf("%s: cannot allocate %s", path, v.Type())
			}
			v.Set(reflect.New(v.Type().Elem()))
		}
		populateThriftValue(t, v.Elem(), path, seq)
		return
	}
	if isThriftNull(v.Type()) {
		v.FieldByName("Valid").SetBool(true)
		populateThriftValue(t, v.FieldByName("V"), path, seq)
		return
	}

	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n := *seq
		*seq++
		if v.OverflowInt(n) {
			n = 1
		}
		v.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		n := uint64(*seq)
		*seq++
		if v.OverflowUint(n) {
			n = 1
		}
		v.SetUint(n)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1.5)
	case reflect.String:
		s := path
		if s == "" {
			s = "value"
		}
		v.SetString(s)
	case reflect.Slice:
		populateThriftSlice(t, v, path, seq)
	case reflect.Array:
		populateThriftArray(t, v, path, seq)
	case reflect.Map:
		populateThriftMap(t, v, path, seq)
	case reflect.Struct:
		fields := thriftStructFields(v.Type())
		if len(fields) == 0 && v.NumField() > 0 {
			t.Fatalf("%s: %s has no thrift-tagged fields to populate", path, v.Type())
		}
		for _, f := range fields {
			fv, ok := thriftValueAt(v, f.index, true)
			child := joinThriftPath(path, f.name)
			if !ok || !fv.CanSet() {
				t.Fatalf("%s: cannot set field of type %s", child, v.Type())
			}
			populateThriftValue(t, fv, child, seq)
			// A zero value is omitted for optional fields, and it is
			// indistinguishable from a field the decoder never wrote.
			if fv.IsZero() && !isEmptyThriftStruct(fv) {
				t.Fatalf("%s: populated value is still zero; the decoder could skip it without this test noticing", child)
			}
		}
	default:
		t.Fatalf("%s: cannot populate thrift type %s", path, v.Type())
	}
}

func populateThriftSlice(t *testing.T, v reflect.Value, path string, seq *int64) {
	t.Helper()
	elemType := v.Type().Elem()
	if elemType.Kind() == reflect.Uint8 && elemType.PkgPath() == "" && elemType.Name() == "" {
		b := []byte(path)
		if len(b) == 0 {
			b = []byte{1}
		}
		v.Set(reflect.ValueOf(b).Convert(v.Type()))
		return
	}
	elem := reflect.New(elemType).Elem()
	populateThriftValue(t, elem, path+"[0]", seq)
	s := reflect.MakeSlice(v.Type(), 1, 1)
	s.Index(0).Set(elem)
	v.Set(s)
}

func populateThriftArray(t *testing.T, v reflect.Value, path string, seq *int64) {
	t.Helper()
	elemType := v.Type().Elem()
	if elemType.Kind() == reflect.Uint8 {
		for i := range v.Len() {
			b := byte(i + 1)
			v.Index(i).SetUint(uint64(b))
		}
		return
	}
	for i := range v.Len() {
		populateThriftValue(t, v.Index(i), fmt.Sprintf("%s[%d]", path, i), seq)
	}
}

func populateThriftMap(t *testing.T, v reflect.Value, path string, seq *int64) {
	t.Helper()
	key := reflect.New(v.Type().Key()).Elem()
	populateThriftValue(t, key, path+".key", seq)
	if !key.IsValid() || !key.Type().Comparable() {
		t.Fatalf("%s: map key type %s is not comparable", path, key.Type())
	}
	elem := reflect.New(v.Type().Elem()).Elem()
	populateThriftValue(t, elem, path+".value", seq)
	m := reflect.MakeMapWithSize(v.Type(), 1)
	m.SetMapIndex(key, elem)
	v.Set(m)
}

func compareThriftValues(t *testing.T, path string, got, want, reflected reflect.Value, seen map[string]bool) {
	t.Helper()
	if _, skip := decodePageHeaderSkippedFields[path]; skip {
		seen[path] = true
		compareSkippedThriftField(t, path, got, want, reflected)
		return
	}

	if got.Kind() == reflect.Pointer || want.Kind() == reflect.Pointer || reflected.Kind() == reflect.Pointer {
		gotNil := !got.IsValid() || (got.Kind() == reflect.Pointer && got.IsNil())
		wantNil := !want.IsValid() || (want.Kind() == reflect.Pointer && want.IsNil())
		refNil := !reflected.IsValid() || (reflected.Kind() == reflect.Pointer && reflected.IsNil())
		if gotNil || wantNil || refNil {
			if gotNil != wantNil || refNil != wantNil {
				t.Errorf("%s: nil mismatch: decodePageHeader nil=%v, encoded nil=%v, thrift.Unmarshal nil=%v", path, gotNil, wantNil, refNil)
			}
			return
		}
		compareThriftValues(t, path, got.Elem(), want.Elem(), reflected.Elem(), seen)
		return
	}

	if want.IsValid() && isThriftNull(want.Type()) {
		compareThriftNull(t, path, got, want, reflected, seen)
		return
	}

	switch want.Kind() {
	case reflect.Struct:
		compareThriftStruct(t, path, got, want, reflected, seen)
	case reflect.Slice, reflect.Array:
		compareThriftSequence(t, path, got, want, reflected, seen)
	case reflect.Map:
		compareThriftMap(t, path, got, want, reflected, seen)
	default:
		compareThriftLeaf(t, path, got, want, reflected)
	}
}

func compareSkippedThriftField(t *testing.T, path string, got, want, reflected reflect.Value) {
	t.Helper()
	if !got.IsValid() || !got.IsZero() {
		t.Errorf("%s: decodePageHeader populated a field listed in decodePageHeaderSkippedFields: got %s", path, formatThriftValue(got))
	}
	if !want.IsValid() || want.IsZero() {
		t.Errorf("%s: skipped field is zero on the encoded header, so this test does not prove decodePageHeader skipped it", path)
	}
	if !thriftValuesEqual(want, reflected) {
		t.Errorf("%s: thrift.Unmarshal = %s, encoded value = %s", path, formatThriftValue(reflected), formatThriftValue(want))
	}
}

func compareThriftNull(t *testing.T, path string, got, want, reflected reflect.Value, seen map[string]bool) {
	t.Helper()
	if !isThriftNull(got.Type()) || !isThriftNull(reflected.Type()) {
		t.Errorf("%s: expected thrift.Null, decodePageHeader=%s encoded=%s thrift.Unmarshal=%s", path, got.Type(), want.Type(), reflected.Type())
		return
	}
	gotValid := got.FieldByName("Valid").Bool()
	wantValid := want.FieldByName("Valid").Bool()
	refValid := reflected.FieldByName("Valid").Bool()
	if gotValid != wantValid || refValid != wantValid {
		t.Errorf("%s: optional field presence: decodePageHeader Valid=%v, encoded Valid=%v, thrift.Unmarshal Valid=%v", path, gotValid, wantValid, refValid)
	}
	// Keep the path on V. Children are DataPageHeader.NumValues, not
	// DataPageHeader.V.NumValues, because V is the thrift.Null wrapper.
	compareThriftValues(t, path, got.FieldByName("V"), want.FieldByName("V"), reflected.FieldByName("V"), seen)
}

func compareThriftStruct(t *testing.T, path string, got, want, reflected reflect.Value, seen map[string]bool) {
	t.Helper()
	if got.Type() != want.Type() || reflected.Type() != want.Type() {
		t.Errorf("%s: type mismatch: decodePageHeader=%s encoded=%s thrift.Unmarshal=%s", path, got.Type(), want.Type(), reflected.Type())
		return
	}
	fields := thriftStructFields(want.Type())
	if len(fields) == 0 && want.NumField() > 0 {
		t.Errorf("%s: %s has fields but no thrift tags", path, want.Type())
	}
	for _, f := range fields {
		child := joinThriftPath(path, f.name)
		gv, gok := thriftValueAt(got, f.index, false)
		wv, wok := thriftValueAt(want, f.index, false)
		rv, rok := thriftValueAt(reflected, f.index, false)
		if !gok || !wok || !rok {
			t.Errorf("%s: missing value: decodePageHeader present=%v, encoded present=%v, thrift.Unmarshal present=%v", child, gok, wok, rok)
			if _, skip := decodePageHeaderSkippedFields[child]; skip {
				seen[child] = true
			}
			continue
		}
		compareThriftValues(t, child, gv, wv, rv, seen)
	}
}

func compareThriftSequence(t *testing.T, path string, got, want, reflected reflect.Value, seen map[string]bool) {
	t.Helper()
	if got.Kind() != want.Kind() || reflected.Kind() != want.Kind() || got.Len() != want.Len() || reflected.Len() != want.Len() {
		compareThriftLeaf(t, path, got, want, reflected)
		return
	}
	elem := want.Type().Elem()
	if elem.Kind() != reflect.Struct && elem.Kind() != reflect.Pointer && elem.Kind() != reflect.Interface {
		compareThriftLeaf(t, path, got, want, reflected)
		return
	}
	for i := range want.Len() {
		compareThriftValues(t, fmt.Sprintf("%s[%d]", path, i), got.Index(i), want.Index(i), reflected.Index(i), seen)
	}
}

func compareThriftMap(t *testing.T, path string, got, want, reflected reflect.Value, seen map[string]bool) {
	t.Helper()
	if got.Kind() != reflect.Map || reflected.Kind() != reflect.Map || got.Len() != want.Len() || reflected.Len() != want.Len() {
		compareThriftLeaf(t, path, got, want, reflected)
		return
	}
	elem := want.Type().Elem()
	nested := elem.Kind() == reflect.Struct || elem.Kind() == reflect.Pointer || elem.Kind() == reflect.Interface
	for _, key := range want.MapKeys() {
		gv := got.MapIndex(key)
		rv := reflected.MapIndex(key)
		wv := want.MapIndex(key)
		child := path + "[" + fmt.Sprint(key.Interface()) + "]"
		if !gv.IsValid() || !rv.IsValid() {
			t.Errorf("%s: missing map key %s", child, formatThriftValue(key))
			continue
		}
		if nested {
			compareThriftValues(t, child, gv, wv, rv, seen)
			continue
		}
		compareThriftLeaf(t, child, gv, wv, rv)
	}
}

func compareThriftLeaf(t *testing.T, path string, got, want, reflected reflect.Value) {
	t.Helper()
	if thriftValuesEqual(got, want) && thriftValuesEqual(want, reflected) {
		return
	}
	if got.IsValid() && got.IsZero() && want.IsValid() && !want.IsZero() {
		t.Errorf("%s: hand-written decoder did not handle this field: decodePageHeader produced %s, encoded value is %s, thrift.Unmarshal produced %s", path, formatThriftValue(got), formatThriftValue(want), formatThriftValue(reflected))
		return
	}
	t.Errorf("%s: decodePageHeader=%s encoded=%s thrift.Unmarshal=%s", path, formatThriftValue(got), formatThriftValue(want), formatThriftValue(reflected))
}

func thriftValuesEqual(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	return reflect.DeepEqual(a.Interface(), b.Interface())
}

func formatThriftValue(v reflect.Value) string {
	if !v.IsValid() {
		return "<invalid>"
	}
	return fmt.Sprintf("%#v", v.Interface())
}
