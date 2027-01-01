package parquet

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/jsonlite"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/internal/memory"
	"github.com/parquet-go/parquet-go/sparse"
	"google.golang.org/protobuf/types/known/structpb"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func TestStructpbSimple(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64            `parquet:"id"`
		Data *structpb.Struct `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	testData := must(structpb.NewStruct(map[string]any{
		"name":   "Alice",
		"age":    float64(30),
		"active": true,
	}))

	records := []WriteRecord{
		{ID: 1, Data: testData},
		{ID: 2, Data: nil},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"name":   "Alice",
		"age":    float64(30),
		"active": true,
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}

	if len(readRecords[1].Data) != 0 {
		t.Errorf("expected empty for second record, got: %s", string(readRecords[1].Data))
	}
}

func TestStructpbNested(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64            `parquet:"id"`
		Data *structpb.Struct `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	testData := must(structpb.NewStruct(map[string]any{
		"user": map[string]any{
			"name": "Alice",
			"age":  float64(30),
			"address": map[string]any{
				"street": "123 Main St",
				"city":   "NYC",
			},
		},
	}))

	records := []WriteRecord{
		{ID: 1, Data: testData},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"user": map[string]any{
			"name": "Alice",
			"age":  float64(30),
			"address": map[string]any{
				"street": "123 Main St",
				"city":   "NYC",
			},
		},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestStructpbWithArrays(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64            `parquet:"id"`
		Data *structpb.Struct `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	testData := must(structpb.NewStruct(map[string]any{
		"tags":   []any{"admin", "developer", "reviewer"},
		"scores": []any{float64(95), float64(87), float64(92)},
	}))

	records := []WriteRecord{
		{ID: 1, Data: testData},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"tags":   []any{"admin", "developer", "reviewer"},
		"scores": []any{float64(95), float64(87), float64(92)},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestStructpbEmptyAndNull(t *testing.T) {
	type ReadRecord struct {
		ID    int64  `parquet:"id"`
		Data1 []byte `parquet:"data1"`
		Data2 []byte `parquet:"data2,optional"`
	}

	type WriteRecord struct {
		ID    int64            `parquet:"id"`
		Data1 *structpb.Struct `parquet:"data1"`
		Data2 *structpb.Struct `parquet:"data2,optional"`
	}

	schema := SchemaOf(ReadRecord{})

	emptyStruct := must(structpb.NewStruct(map[string]any{}))

	records := []WriteRecord{
		{ID: 1, Data1: emptyStruct, Data2: nil},
		{ID: 2, Data1: nil, Data2: emptyStruct},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	expected := []ReadRecord{
		{ID: 1, Data1: []byte("{}"), Data2: nil},
		{ID: 2, Data1: []byte{}, Data2: []byte("{}")},
	}
	if !reflect.DeepEqual(readRecords, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, readRecords)
	}
}

func TestStructpbComplexNesting(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64            `parquet:"id"`
		Data *structpb.Struct `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	testData := must(structpb.NewStruct(map[string]any{
		"items": []any{
			map[string]any{
				"name": "item1",
				"metadata": map[string]any{
					"tags":   []any{"tag1", "tag2"},
					"scores": []any{float64(10), float64(20)},
				},
			},
			map[string]any{
				"name": "item2",
				"metadata": map[string]any{
					"tags":   []any{},
					"scores": []any{float64(40)},
				},
			},
		},
	}))

	records := []WriteRecord{
		{ID: 1, Data: testData},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"items": []any{
			map[string]any{
				"name": "item1",
				"metadata": map[string]any{
					"tags":   []any{"tag1", "tag2"},
					"scores": []any{float64(10), float64(20)},
				},
			},
			map[string]any{
				"name": "item2",
				"metadata": map[string]any{
					"tags":   []any{},
					"scores": []any{float64(40)},
				},
			},
		},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestStructpbRoundTrip(t *testing.T) {
	type WriteRecord struct {
		ID   int64            `parquet:"id"`
		Data *structpb.Struct `parquet:"data"`
	}

	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	original := must(structpb.NewStruct(map[string]any{
		"string":  "hello",
		"number":  float64(42),
		"boolean": true,
		"null":    nil,
		"array":   []any{float64(1), float64(2), float64(3)},
		"object": map[string]any{
			"nested": "value",
		},
	}))

	records := []WriteRecord{
		{ID: 1, Data: original},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"string":  "hello",
		"number":  float64(42),
		"boolean": true,
		"null":    nil,
		"array":   []any{float64(1), float64(2), float64(3)},
		"object": map[string]any{
			"nested": "value",
		},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestJsonliteSimple(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64           `parquet:"id"`
		Data *jsonlite.Value `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	records := []WriteRecord{
		{ID: 1, Data: must(jsonlite.Parse(`{"name":"Alice","age":30,"active":true}`))},
		{ID: 2, Data: nil},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"name":   "Alice",
		"age":    float64(30),
		"active": true,
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}

	if len(readRecords[1].Data) != 0 {
		t.Errorf("expected empty for second record, got: %s", string(readRecords[1].Data))
	}
}

func TestJsonliteNested(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64           `parquet:"id"`
		Data *jsonlite.Value `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	records := []WriteRecord{
		{
			ID: 1,
			Data: must(jsonlite.Parse(`{
				"user": {
					"name": "Alice",
					"age": 30,
					"address": {
						"street": "123 Main St",
						"city": "NYC"
					}
				}
			}`)),
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"user": map[string]any{
			"name": "Alice",
			"age":  float64(30),
			"address": map[string]any{
				"street": "123 Main St",
				"city":   "NYC",
			},
		},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestJsonliteWithArrays(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64           `parquet:"id"`
		Data *jsonlite.Value `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	records := []WriteRecord{
		{
			ID:   1,
			Data: must(jsonlite.Parse(`{"tags":["admin","developer","reviewer"],"scores":[95,87,92]}`)),
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"tags":   []any{"admin", "developer", "reviewer"},
		"scores": []any{float64(95), float64(87), float64(92)},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestJsonliteEmptyAndNull(t *testing.T) {
	type ReadRecord struct {
		ID    int64  `parquet:"id"`
		Data1 []byte `parquet:"data1"`
		Data2 []byte `parquet:"data2,optional"`
	}

	type WriteRecord struct {
		ID    int64           `parquet:"id"`
		Data1 *jsonlite.Value `parquet:"data1"`
		Data2 *jsonlite.Value `parquet:"data2,optional"`
	}

	schema := SchemaOf(ReadRecord{})

	emptyJSON := must(jsonlite.Parse(`{}`))
	nullJSON := must(jsonlite.Parse(`null`))

	records := []WriteRecord{
		{ID: 1, Data1: emptyJSON, Data2: nil},
		{ID: 2, Data1: nullJSON, Data2: emptyJSON},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	expected := []ReadRecord{
		{ID: 1, Data1: []byte("{}"), Data2: nil},
		{ID: 2, Data1: []byte{}, Data2: []byte("{}")},
	}
	if !reflect.DeepEqual(readRecords, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, readRecords)
	}
}

func TestJsonliteComplexNesting(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64           `parquet:"id"`
		Data *jsonlite.Value `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	records := []WriteRecord{
		{
			ID: 1,
			Data: must(jsonlite.Parse(`{
				"items": [
					{
						"name": "item1",
						"metadata": {
							"tags": ["tag1", "tag2"],
							"scores": [10, 20]
						}
					},
					{
						"name": "item2",
						"metadata": {
							"tags": [],
							"scores": [40]
						}
					}
				]
			}`)),
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"items": []any{
			map[string]any{
				"name": "item1",
				"metadata": map[string]any{
					"tags":   []any{"tag1", "tag2"},
					"scores": []any{float64(10), float64(20)},
				},
			},
			map[string]any{
				"name": "item2",
				"metadata": map[string]any{
					"tags":   []any{},
					"scores": []any{float64(40)},
				},
			},
		},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestJsonliteRoundTrip(t *testing.T) {
	type WriteRecord struct {
		ID   int64           `parquet:"id"`
		Data *jsonlite.Value `parquet:"data"`
	}

	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	original := must(jsonlite.Parse(`{
		"string": "hello",
		"number": 42,
		"boolean": true,
		"null": null,
		"array": [1, 2, 3],
		"object": {
			"nested": "value"
		}
	}`))

	records := []WriteRecord{
		{ID: 1, Data: original},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	var result map[string]any
	if err := json.Unmarshal(readRecords[0].Data, &result); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	expected := map[string]any{
		"string":  "hello",
		"number":  float64(42),
		"boolean": true,
		"null":    nil,
		"array":   []any{float64(1), float64(2), float64(3)},
		"object": map[string]any{
			"nested": "value",
		},
	}
	if !reflect.DeepEqual(result, expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, result)
	}
}

func TestJsonlitePrimitives(t *testing.T) {
	type ReadRecord struct {
		ID      int64  `parquet:"id"`
		String  []byte `parquet:"string"`
		Number  []byte `parquet:"number"`
		Boolean []byte `parquet:"boolean"`
		Null    []byte `parquet:"null"`
	}

	type WriteRecord struct {
		ID      int64           `parquet:"id"`
		String  *jsonlite.Value `parquet:"string"`
		Number  *jsonlite.Value `parquet:"number"`
		Boolean *jsonlite.Value `parquet:"boolean"`
		Null    *jsonlite.Value `parquet:"null"`
	}

	schema := SchemaOf(ReadRecord{})

	records := []WriteRecord{
		{
			ID:      1,
			String:  must(jsonlite.Parse(`"hello"`)),
			Number:  must(jsonlite.Parse(`42.5`)),
			Boolean: must(jsonlite.Parse(`true`)),
			Null:    must(jsonlite.Parse(`null`)),
		},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	expected := ReadRecord{
		ID:      1,
		String:  []byte("hello"),
		Number:  []byte("42.5"),
		Boolean: readRecords[0].Boolean,
		Null:    []byte{},
	}
	if !reflect.DeepEqual(readRecords[0], expected) {
		t.Errorf("mismatch:\nexpected: %+v\ngot: %+v", expected, readRecords[0])
	}
}

func TestJsonliteArrayOfPrimitives(t *testing.T) {
	type ReadRecord struct {
		ID   int64  `parquet:"id"`
		Data []byte `parquet:"data"`
	}

	type WriteRecord struct {
		ID   int64           `parquet:"id"`
		Data *jsonlite.Value `parquet:"data"`
	}

	schema := SchemaOf(ReadRecord{})

	records := []WriteRecord{
		{ID: 1, Data: must(jsonlite.Parse(`[1, 2, 3, 4, 5]`))},
		{ID: 2, Data: must(jsonlite.Parse(`["a", "b", "c"]`))},
		{ID: 3, Data: must(jsonlite.Parse(`[true, false, true]`))},
		{ID: 4, Data: must(jsonlite.Parse(`[]`))},
	}

	buf := new(bytes.Buffer)
	writer := NewGenericWriter[WriteRecord](buf, schema)
	if _, err := writer.Write(records); err != nil {
		t.Fatalf("failed to write records: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	reader := NewGenericReader[ReadRecord](bytes.NewReader(buf.Bytes()))
	defer reader.Close()

	readRecords := make([]ReadRecord, len(records))
	if _, err := reader.Read(readRecords); err != nil && err != io.EOF {
		t.Fatalf("failed to read records: %v", err)
	}

	tests := []struct {
		index    int
		expected string
	}{
		{0, `[1,2,3,4,5]`},
		{1, `["a","b","c"]`},
		{2, `[true,false,true]`},
		{3, `[]`},
	}

	for _, tt := range tests {
		var arr []any
		if err := json.Unmarshal(readRecords[tt.index].Data, &arr); err != nil {
			t.Errorf("record %d: failed to unmarshal: %v", tt.index, err)
		}
	}
}

// TestOptionalListNullVsEmpty tests that nil slices and empty slices are
// distinguishable when written to and read from parquet files with list,optional tags.
// See: https://github.com/parquet-go/parquet-go/issues/7
func TestOptionalListNullVsEmpty(t *testing.T) {
	type Row struct {
		ListTag []int32 `parquet:"list_tag,list,optional"`
	}

	rows := []Row{
		{ListTag: nil},           // null list
		{ListTag: []int32{}},     // empty list
		{ListTag: []int32{1, 2}}, // list with values
	}

	buf := new(bytes.Buffer)
	if err := Write(buf, rows); err != nil {
		t.Fatalf("failed to write parquet: %v", err)
	}

	readRows, err := Read[Row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("failed to read parquet: %v", err)
	}

	if len(readRows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(readRows))
	}

	// Row 0: should be nil (null list)
	if readRows[0].ListTag != nil {
		t.Errorf("row 0: expected nil list, got %v", readRows[0].ListTag)
	}

	// Row 1: should be empty slice (not nil)
	if readRows[1].ListTag == nil {
		t.Errorf("row 1: expected empty slice, got nil")
	} else if len(readRows[1].ListTag) != 0 {
		t.Errorf("row 1: expected empty slice, got %v", readRows[1].ListTag)
	}

	// Row 2: should have values [1, 2]
	if len(readRows[2].ListTag) != 2 || readRows[2].ListTag[0] != 1 || readRows[2].ListTag[1] != 2 {
		t.Errorf("row 2: expected [1, 2], got %v", readRows[2].ListTag)
	}
}

func TestEmptyGroupInterface(t *testing.T) {
	type Record struct {
		ID   int64 `parquet:"id"`
		Data any   `parquet:"data"`
	}

	records := []Record{
		{ID: 1, Data: map[string]any{}},             // Empty map
		{ID: 2, Data: map[string]any{"key": "val"}}, // Non-empty map
		{ID: 3, Data: nil},                          // Nil
	}

	buf := new(bytes.Buffer)
	if err := Write(buf, records); err != nil {
		t.Fatalf("failed to write records with empty groups: %v", err)
	}

	readRecords, err := Read[Record](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("failed to read records: %v", err)
	}

	if len(readRecords) != len(records) {
		t.Errorf("expected %d records, got %d", len(records), len(readRecords))
	}
}

// roundTripRows writes rows with a GenericWriter and reads them back, failing
// the test on any error or panic raised while writing or reading.
func roundTripRows[T any](t *testing.T, rows []T) (out []T) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic: %v", r)
		}
	}()
	buf := new(bytes.Buffer)
	w := NewGenericWriter[T](buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := Read[T](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestOptionalJSONDefinitionLevels tests that optional JSON columns backed by
// string, []byte and json.RawMessage values write a single definition level
// for present values, rather than incrementing it twice and panicking in Close.
// See: https://github.com/parquet-go/parquet-go/issues/621
func TestOptionalJSONDefinitionLevels(t *testing.T) {
	t.Run("string", func(t *testing.T) {
		type R struct {
			S string `parquet:"s,json,optional"`
		}
		rows := []R{{S: `{}`}, {}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("bytes", func(t *testing.T) {
		type R struct {
			B []byte `parquet:"b,json,optional"`
		}
		rows := []R{{B: []byte(`{}`)}, {}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("rawmessage", func(t *testing.T) {
		type R struct {
			J json.RawMessage `parquet:"j,json,optional"`
		}
		rows := []R{{J: json.RawMessage(`{}`)}, {}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("rawmessage-nojsontag", func(t *testing.T) {
		type R struct {
			J json.RawMessage `parquet:"j,optional"`
		}
		rows := []R{{J: json.RawMessage(`{}`)}, {}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("map-value", func(t *testing.T) {
		type R struct {
			M map[string]string `parquet:"m" parquet-value:",json,optional"`
		}
		rows := []R{{M: map[string]string{"a": `{}`, "b": ""}}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("list-element", func(t *testing.T) {
		type R struct {
			L []string `parquet:"l,list" parquet-element:",json,optional"`
		}
		rows := []R{{L: []string{`{}`, ""}}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("list-element-required", func(t *testing.T) {
		type R struct {
			L []string `parquet:"l,list" parquet-element:",json"`
		}
		rows := []R{{L: []string{`{}`, `{"a":1}`}}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("ptr-string", func(t *testing.T) {
		type R struct {
			S *string `parquet:"s,json,optional"`
		}
		s := `{}`
		empty := ""
		rows := []R{{S: &s}, {}, {S: &empty}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("ptr-bytes", func(t *testing.T) {
		type R struct {
			B *[]byte `parquet:"b,json,optional"`
		}
		b := []byte(`{}`)
		empty := []byte{}
		rows := []R{{B: &b}, {}, {B: &empty}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	// A required *string column has no definition level. Nil is the JSON text
	// "null", not a parquet null, and must keep round-tripping that way.
	t.Run("ptr-string-required", func(t *testing.T) {
		type R struct {
			S *string `parquet:"s,json"`
		}
		s := `{}`
		empty := ""
		rows := []R{{S: &s}, {}, {S: &empty}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
}

// assertRowsEqual fails the test if got does not deeply equal want.
func assertRowsEqual[T any](t *testing.T, want, got []T) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Errorf("rows mismatch:\nwant: %+v\ngot:  %+v", want, got)
	}
}

// TestOptionalColumnBufferWriteValuesNilAtMaxDefinitionLevel verifies that an
// empty writeValues call at maxDefinitionLevel (such as a nil pointer for a
// required field inside an optional group, or a nil required group) writes a
// physical zero to the base column instead of dropping the value and shifting
// subsequent rows.
func TestOptionalColumnBufferWriteValuesNilAtMaxDefinitionLevel(t *testing.T) {
	t.Run("int32", func(t *testing.T) {
		type writeInner struct {
			V *int32 `parquet:"v"`
		}
		type writeOuter struct {
			Sub *writeInner `parquet:"sub,optional"`
		}
		type readInner struct {
			V int32 `parquet:"v"`
		}
		type readOuter struct {
			Sub *readInner `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"v": Int(32),
			}),
		})

		seven := int32(7)
		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeInner{V: nil}},
			{Sub: nil},
			{Sub: &writeInner{V: &seven}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
		defer pages.Close()
		pg, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		data := pg.Data()
		if pg.NumValues() != 3 || pg.NumNulls() != 1 || len(data.Int32()) != 2 {
			t.Fatalf("short or misaligned page: NumValues=%d NumNulls=%d len(Int32)=%d values=%v",
				pg.NumValues(), pg.NumNulls(), len(data.Int32()), data.Int32())
		}

		got, err := Read[readOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []readOuter{
			{Sub: &readInner{V: 0}},
			{Sub: nil},
			{Sub: &readInner{V: 7}},
		}
		assertRowsEqual(t, want, got)
	})

	t.Run("dictionary", func(t *testing.T) {
		type writeInner struct {
			V *int32 `parquet:"v"`
		}
		type writeOuter struct {
			Sub *writeInner `parquet:"sub,optional"`
		}
		type readInner struct {
			V int32 `parquet:"v"`
		}
		type readOuter struct {
			Sub *readInner `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"v": Encoded(Int(32), &RLEDictionary),
			}),
		})

		seven := int32(7)
		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeInner{V: nil}},
			{Sub: nil},
			{Sub: &writeInner{V: &seven}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
		defer pages.Close()
		pg, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		data := pg.Data()
		if pg.NumValues() != 3 || pg.NumNulls() != 1 || len(data.Int32()) != 2 {
			t.Fatalf("short or misaligned page: NumValues=%d NumNulls=%d stored=%d indices=%v",
				pg.NumValues(), pg.NumNulls(), len(data.Int32()), data.Int32())
		}

		got, err := Read[readOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []readOuter{
			{Sub: &readInner{V: 0}},
			{Sub: nil},
			{Sub: &readInner{V: 7}},
		}
		assertRowsEqual(t, want, got)
	})

	t.Run("string", func(t *testing.T) {
		type writeInner struct {
			S *string `parquet:"s"`
		}
		type writeOuter struct {
			Sub *writeInner `parquet:"sub,optional"`
		}
		type readInner struct {
			S string `parquet:"s"`
		}
		type readOuter struct {
			Sub *readInner `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"s": String(),
			}),
		})

		hello := "hello"
		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeInner{S: nil}},
			{Sub: nil},
			{Sub: &writeInner{S: &hello}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		got, err := Read[readOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []readOuter{
			{Sub: &readInner{S: ""}},
			{Sub: nil},
			{Sub: &readInner{S: "hello"}},
		}
		assertRowsEqual(t, want, got)
	})

	t.Run("optional-field-remains-null", func(t *testing.T) {
		type inner struct {
			V *int32 `parquet:"v,optional"`
		}
		type outer struct {
			Sub *inner `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"v": Optional(Int(32)),
			}),
		})

		seven := int32(7)
		gbuf := NewGenericBuffer[outer](schema)
		if _, err := gbuf.Write([]outer{
			{Sub: &inner{V: nil}},
			{Sub: nil},
			{Sub: &inner{V: &seven}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[outer](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
		defer pages.Close()
		pg, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		data := pg.Data()
		if pg.NumValues() != 3 || pg.NumNulls() != 2 || len(data.Int32()) != 1 {
			t.Fatalf("unexpected page: NumValues=%d NumNulls=%d len(Int32)=%d values=%v",
				pg.NumValues(), pg.NumNulls(), len(data.Int32()), data.Int32())
		}

		got, err := Read[outer](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []outer{
			{Sub: &inner{V: nil}},
			{Sub: nil},
			{Sub: &inner{V: &seven}},
		}
		assertRowsEqual(t, want, got)
	})

	// A nil required group forwards an empty writeValues at the definition
	// level of the present optional parent. Plain encoding stores a zero.
	t.Run("plain-group", func(t *testing.T) {
		type child struct {
			V int32 `parquet:"v"`
		}
		type writeMid struct {
			Child *child `parquet:"child"`
		}
		type writeOuter struct {
			Sub *writeMid `parquet:"sub,optional"`
		}
		type readChild struct {
			V int32 `parquet:"v"`
		}
		type readMid struct {
			Child readChild `parquet:"child"`
		}
		type readOuter struct {
			Sub *readMid `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"child": Group{
					"v": Int(32),
				},
			}),
		})

		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeMid{Child: nil}},
			{Sub: nil},
			{Sub: &writeMid{Child: &child{V: 7}}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
		defer pages.Close()
		pg, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		data := pg.Data()
		if pg.NumValues() != 3 || pg.NumNulls() != 1 || len(data.Int32()) != 2 || data.Int32()[0] != 0 || data.Int32()[1] != 7 {
			t.Fatalf("short or misaligned page: NumValues=%d NumNulls=%d values=%v",
				pg.NumValues(), pg.NumNulls(), data.Int32())
		}

		got, err := Read[readOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []readOuter{
			{Sub: &readMid{Child: readChild{V: 0}}},
			{Sub: nil},
			{Sub: &readMid{Child: readChild{V: 7}}},
		}
		assertRowsEqual(t, want, got)
	})

	t.Run("dictionary-group", func(t *testing.T) {
		type child struct {
			V int32 `parquet:"v"`
		}
		type writeMid struct {
			Child *child `parquet:"child"`
		}
		type writeOuter struct {
			Sub *writeMid `parquet:"sub,optional"`
		}
		type readChild struct {
			V int32 `parquet:"v"`
		}
		type readMid struct {
			Child readChild `parquet:"child"`
		}
		type readOuter struct {
			Sub *readMid `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"child": Group{
					"v": Encoded(Int(32), &RLEDictionary),
				},
			}),
		})

		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeMid{Child: nil}},
			{Sub: nil},
			{Sub: &writeMid{Child: &child{V: 7}}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
		defer pages.Close()
		pg, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		data := pg.Data()
		if pg.NumValues() != 3 || pg.NumNulls() != 1 || len(data.Int32()) != 2 {
			t.Fatalf("short or misaligned page: NumValues=%d NumNulls=%d stored=%d indices=%v",
				pg.NumValues(), pg.NumNulls(), len(data.Int32()), data.Int32())
		}

		got, err := Read[readOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []readOuter{
			{Sub: &readMid{Child: readChild{V: 0}}},
			{Sub: nil},
			{Sub: &readMid{Child: readChild{V: 7}}},
		}
		assertRowsEqual(t, want, got)
	})

	t.Run("int96-group", func(t *testing.T) {
		type child struct {
			V deprecated.Int96 `parquet:"v"`
		}
		type writeMid struct {
			Child *child `parquet:"child"`
		}
		type writeOuter struct {
			Sub *writeMid `parquet:"sub,optional"`
		}
		type readChild struct {
			V deprecated.Int96 `parquet:"v"`
		}
		type readMid struct {
			Child readChild `parquet:"child"`
		}
		type readOuter struct {
			Sub *readMid `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"child": Group{
					"v": Leaf(Int96Type),
				},
			}),
		})

		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeMid{Child: nil}},
			{Sub: nil},
			{Sub: &writeMid{Child: &child{V: deprecated.Int96{7, 0, 0}}}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("open file: %v", err)
		}
		pages := f.RowGroups()[0].ColumnChunks()[0].Pages()
		defer pages.Close()
		pg, err := pages.ReadPage()
		if err != nil {
			t.Fatalf("read page: %v", err)
		}
		data := pg.Data()
		values := data.Int96()
		if pg.NumValues() != 3 || pg.NumNulls() != 1 || len(values) != 2 || values[0] != (deprecated.Int96{}) || values[1] != (deprecated.Int96{7, 0, 0}) {
			t.Fatalf("short or misaligned page: NumValues=%d NumNulls=%d values=%v",
				pg.NumValues(), pg.NumNulls(), values)
		}

		got, err := Read[readOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []readOuter{
			{Sub: &readMid{Child: readChild{V: deprecated.Int96{}}}},
			{Sub: nil},
			{Sub: &readMid{Child: readChild{V: deprecated.Int96{7, 0, 0}}}},
		}
		assertRowsEqual(t, want, got)
	})

	// An optional leaf under the nil required group stays null. Only the
	// required dictionary leaf is a present zero.
	t.Run("dictionary-group-optional-sibling", func(t *testing.T) {
		type child struct {
			V int32  `parquet:"v"`
			O *int32 `parquet:"o,optional"`
		}
		type writeMid struct {
			Child *child `parquet:"child"`
		}
		type writeOuter struct {
			Sub *writeMid `parquet:"sub,optional"`
		}

		schema := NewSchema("outer", Group{
			"sub": Optional(Group{
				"child": Group{
					"o": Optional(Int(32)),
					"v": Encoded(Int(32), &RLEDictionary),
				},
			}),
		})

		seven := int32(7)
		three := int32(3)
		gbuf := NewGenericBuffer[writeOuter](schema)
		if _, err := gbuf.Write([]writeOuter{
			{Sub: &writeMid{Child: nil}},
			{Sub: nil},
			{Sub: &writeMid{Child: &child{V: seven, O: &three}}},
		}); err != nil {
			t.Fatalf("write buffer: %v", err)
		}

		buf := new(bytes.Buffer)
		w := NewGenericWriter[writeOuter](buf, schema)
		if _, err := w.WriteRowGroup(gbuf); err != nil {
			t.Fatalf("write row group: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		got, err := Read[writeOuter](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatalf("read rows: %v", err)
		}
		want := []writeOuter{
			{Sub: &writeMid{Child: &child{V: 0, O: nil}}},
			{Sub: nil},
			{Sub: &writeMid{Child: &child{V: seven, O: &three}}},
		}
		assertRowsEqual(t, want, got)
	})
}

func TestIndexedColumnBufferWriteNullStoresZero(t *testing.T) {
	cases := []struct {
		name string
		typ  Type
		zero Value
	}{
		{name: "boolean", typ: BooleanType, zero: BooleanValue(false)},
		{name: "int32", typ: Int32Type, zero: Int32Value(0)},
		{name: "int64", typ: Int64Type, zero: Int64Value(0)},
		{name: "int96", typ: Int96Type, zero: Int96Value(deprecated.Int96{})},
		{name: "float", typ: FloatType, zero: FloatValue(0)},
		{name: "double", typ: DoubleType, zero: DoubleValue(0)},
		{name: "byte-array", typ: ByteArrayType, zero: ByteArrayValue(nil)},
		{name: "fixed", typ: FixedLenByteArrayType(4), zero: FixedLenByteArrayValue(make([]byte, 4))},
		{name: "be128", typ: FixedLenByteArrayType(16), zero: FixedLenByteArrayValue(make([]byte, 16))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dict := tc.typ.NewDictionary(0, 0, tc.typ.NewValues(nil, nil))
			col := dict.Type().NewColumnBuffer(0, 4).(*indexedColumnBuffer)
			col.writeNull(columnLevels{})
			if col.Len() != 1 {
				t.Fatalf("expected 1 value, got %d", col.Len())
			}
			got := dict.Index(col.values[0])
			if tc.typ.Compare(got, tc.zero) != 0 {
				t.Fatalf("stored %+v, want zero %+v", got, tc.zero)
			}
		})
	}
}

// Compare the columnar pointer path with writes of one row at a time. Distinct
// payloads across scratch boundaries catch both offsets and premature reuse.
func TestPointerLeafBatches(t *testing.T) {
	type record struct {
		I      *int64
		F      *float64
		S      *string
		D      *string `parquet:",dict"`
		B      *bool
		Bytes  *[]byte
		Time   *time.Time
		I8     *int8
		I16    *int16
		I32    *int32
		Int    *int
		Uint   *uint
		U8     *uint8
		U16    *uint16
		U32    *uint32
		U64    *uint64
		F32    *float32
		Narrow *int64     `parquet:",int(32)"`
		Widen  *int32     `parquet:",int(64)"`
		Millis *time.Time `parquet:",timestamp(millisecond)"`
		Micros *time.Time `parquet:",timestamp(microsecond)"`
		Date   *time.Time `parquet:",date"`
	}
	for _, n := range []int{0, 1, 2, 15, 16, 31, 32, 255, 256, 257, 1025} {
		for _, pattern := range []string{"present", "null", "alternating", "mixed", "tail"} {
			t.Run(fmt.Sprintf("%d/%s", n, pattern), func(t *testing.T) {
				rows := make([]record, n)
				for i := range rows {
					if pattern == "null" || (pattern == "alternating" && i%2 == 0) ||
						(pattern == "mixed" && i%10 == 0) || (pattern == "tail" && i >= 32 && i%2 == 0) {
						continue
					}
					x, f, s, b := int64(i%7), float64(i)/3, fmt.Sprint(i), i%3 == 0
					data := []byte(s)
					ts := time.Unix(int64(i), 0).UTC()
					if i%7 == 0 {
						x, f, s, b, data, ts = 0, 0, "", false, nil, time.Time{}
					}
					i8, i16, i32, integer := int8(-x), int16(-x), int32(-x), int(-x)
					u8, u16, u32, u64, unsigned := uint8(x), uint16(x), uint32(x), uint64(x), uint(x)
					if x != 0 {
						u8 |= 1 << 7
						u16 |= 1 << 15
						u32 |= 1 << 31
						u64 |= 1 << 63
						unsigned = ^unsigned
					}
					f32 := float32(f)
					rows[i] = record{&x, &f, &s, &s, &b, &data, &ts,
						&i8, &i16, &i32, &integer, &unsigned, &u8, &u16, &u32, &u64, &f32,
						&x, &i32, &ts, &ts, &ts}
				}
				batch, scalar := NewGenericBuffer[record](), NewGenericBuffer[record]()
				for range 2 {
					batch.Reset()
					scalar.Reset()
					if _, err := batch.Write(rows); err != nil {
						t.Fatal(err)
					}
					for i := range rows {
						if _, err := scalar.Write(rows[i : i+1]); err != nil {
							t.Fatal(err)
						}
					}
					for i, column := range batch.ColumnBuffers() {
						want := make([]Value, column.NumValues())
						got := make([]Value, len(want))
						if _, err := column.ReadValuesAt(got, 0); err != nil && err != io.EOF {
							t.Fatal(err)
						}
						if _, err := scalar.ColumnBuffers()[i].ReadValuesAt(want, 0); err != nil && err != io.EOF {
							t.Fatal(err)
						}
						for j := range want {
							if !DeepEqual(want[j], got[j]) {
								t.Fatalf("column %d value %d: want %+v, got %+v", i, j, want[j], got[j])
							}
						}
					}
					// Clearing/recycling the scratch must not affect a completed file.
					var a, b bytes.Buffer
					wa, wb := NewGenericWriter[record](&a), NewGenericWriter[record](&b)
					if _, err := wa.Write(rows); err != nil {
						t.Fatal(err)
					}
					for i := range rows {
						if _, err := wb.Write(rows[i : i+1]); err != nil {
							t.Fatal(err)
						}
					}
					if err := wa.Close(); err != nil {
						t.Fatal(err)
					}
					if err := wb.Close(); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(a.Bytes(), b.Bytes()) {
						t.Fatal("batch and scalar files differ")
					}
				}
			})
		}
	}
	t.Run("append-after-read", func(t *testing.T) {
		type row struct {
			S *string
			B *[]byte
		}
		value := "prefix"
		data, empty := []byte(value), ""
		batches := [][]row{{{&value, &data}, {}}, {{&empty, &data}}, {{&value, nil}}}
		buf := NewGenericBuffer[row]()
		for range 2 {
			buf.Reset()
			var want []row
			for _, batch := range batches {
				if _, err := buf.Write(batch); err != nil {
					t.Fatal(err)
				}
				want = append(want, batch...)
				reader := NewGenericRowGroupReader[row](buf)
				got := make([]row, len(want))
				n, err := reader.Read(got)
				reader.Close()
				if err != nil && err != io.EOF {
					t.Fatal(err)
				}
				if n != len(want) {
					t.Fatalf("read %d rows, want %d", n, len(want))
				}
				assertRowsEqual(t, want, got)
			}
		}
	})
	t.Run("nested", func(t *testing.T) {
		type nested struct{ Item *record }
		zero := int64(0)
		rows := []nested{{}, {Item: &record{}}, {Item: &record{I: &zero}}}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
	t.Run("optional-value-group", func(t *testing.T) {
		type nested struct {
			Item record `parquet:",optional"`
		}
		zero := int64(0)
		rows := make([]nested, 16)
		for i := range rows {
			rows[i].Item.I = &zero
		}
		assertRowsEqual(t, rows, roundTripRows(t, rows))
	})
}

type countingPointerColumn struct {
	ColumnBuffer
	calls              int
	beforeWrite        func(sparse.Array)
	dictionaryOverride Dictionary
}

func (c *countingPointerColumn) Dictionary() Dictionary {
	if c.dictionaryOverride != nil {
		return c.dictionaryOverride
	}
	return c.ColumnBuffer.Dictionary()
}

func (c *countingPointerColumn) writeValues(l columnLevels, a sparse.Array) {
	if c.beforeWrite != nil {
		c.beforeWrite(a)
	}
	c.calls++
	c.ColumnBuffer.writeValues(l, a)
}

func (c *countingPointerColumn) writeNull(l columnLevels) {
	c.calls++
	c.ColumnBuffer.writeNull(l)
}

func TestPointerLeafBatchDispatch(t *testing.T) {
	type row struct {
		I *int64
		F *float64
		S *string
		B *bool
	}
	for _, nonnil := range []bool{true, false} {
		rows := make([]row, 1024)
		if nonnil {
			for i := range rows {
				x, f, s, b := int64(i), float64(i), "hello", true
				rows[i] = row{&x, &f, &s, &b}
			}
		}
		buf := NewGenericBuffer[row]()
		counters := make([]*countingPointerColumn, len(buf.base.columns))
		for i, c := range buf.base.columns {
			counters[i] = &countingPointerColumn{ColumnBuffer: c}
			buf.base.columns[i] = counters[i]
		}
		n, err := buf.Write(rows)
		if err != nil || n != len(rows) {
			t.Fatal(n, err)
		}
		for i, c := range counters {
			if c.calls > 64 {
				t.Errorf("nonnull=%v column=%d: %d write calls for %d rows, want at most 64", nonnil, i, c.calls, n)
			}
		}
	}
	t.Run("dictionary-wrapper", func(t *testing.T) {
		type record struct {
			S *string `parquet:",dict"`
		}
		for _, size := range []int{1, 32} {
			buf := NewGenericBuffer[record]()
			column := buf.base.columns[0]
			counter := &countingPointerColumn{ColumnBuffer: column, dictionaryOverride: struct{ Dictionary }{column.Dictionary()}}
			buf.base.columns[0] = counter
			rows := make([]record, size)
			for i := range rows {
				s := fmt.Sprint(i)
				rows[i].S = &s
			}
			if n, err := buf.Write(rows); n != len(rows) || err != nil {
				t.Fatal(n, err)
			}
			if counter.calls != len(rows) {
				t.Fatalf("wrapped dictionary: got %d writes, want scalar dispatch", counter.calls)
			}
			values := make([]Value, len(rows))
			if _, err := column.ReadValuesAt(values, 0); err != nil && err != io.EOF {
				t.Fatal(err)
			}
			for i, v := range values {
				if string(v.ByteArray()) != *rows[i].S {
					t.Fatalf("value %d: %q", i, v.ByteArray())
				}
			}
		}
	})

}

func TestPointerLeafDictionaryByteBudget(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 256<<10)
	t.Run("string", func(t *testing.T) { testPointerLeafDictionaryByteBudget(t, string(payload)) })
	t.Run("bytes", func(t *testing.T) { testPointerLeafDictionaryByteBudget(t, payload) })
}

func testPointerLeafDictionaryByteBudget[T string | []byte](t *testing.T, payload T) {
	t.Helper()
	type row struct {
		V *T `parquet:",dict"`
	}
	// Repeated references exceed the conservative batch byte budget without
	// allocating a multi-gigabyte dictionary. Stop before inserting payloads.
	rows := make([]row, int(uint64(math.MaxUint32)/uint64(len(payload))))
	for i := range rows {
		rows[i].V = &payload
	}
	buf := NewGenericBuffer[row]()
	if _, err := buf.Write(rows[:1]); err != nil {
		t.Fatal(err)
	}
	writeSize := 0
	stopped := new(int)
	buf.base.columns[0] = &countingPointerColumn{ColumnBuffer: buf.base.columns[0], beforeWrite: func(values sparse.Array) {
		writeSize = values.Len()
		panic(stopped)
	}}
	func() {
		defer func() {
			if p := recover(); p != stopped {
				t.Fatalf("unexpected panic: %v", p)
			}
		}()
		buf.Write(rows)
	}()
	if writeSize != 1 {
		t.Fatalf("over-budget run dispatched %d values together, want scalar writes", writeSize)
	}
}

func TestPointerLeafScratchClear(t *testing.T) {
	t.Run("string", func(t *testing.T) { testPointerLeafScratchClear(t, "payload") })
	t.Run("bytes", func(t *testing.T) { testPointerLeafScratchClear(t, []byte("payload")) })
	t.Run("time", func(t *testing.T) { testPointerLeafScratchClear(t, time.Now()) })
}

func testPointerLeafScratchClear[T pointerLeafValue](t *testing.T, value T) {
	t.Helper()
	for _, panicking := range []bool{false, true} {
		t.Run(fmt.Sprintf("panic=%v", panicking), func(t *testing.T) {
			var pool memory.Pool[[256]T]
			var held sparse.Array
			calls := 0
			stopped := new(int)
			write := writeRowsFuncOfPointerLeaf(0, func(_ []ColumnBuffer, _ columnLevels, values sparse.Array) {
				if calls == 0 {
					held = values
				}
				calls++
				if panicking && calls == 2 {
					panic(stopped)
				}
			}, &pool)
			rows := make([]*T, 257)
			for i := range rows {
				rows[i] = &value
			}
			func() {
				defer func() {
					p := recover()
					if (panicking && p != stopped) || (!panicking && p != nil) {
						t.Fatalf("unexpected panic: %v", p)
					}
				}()
				write([]ColumnBuffer{Int64Type.NewColumnBuffer(0, 1)}, columnLevels{}, makeArrayFromSlice(rows))
			}()
			if calls != 2 || held.Len() != 256 {
				t.Fatalf("got %d child calls, first batch length %d", calls, held.Len())
			}
			// Inspect the live reference at return, without another pool Get
			// that could reset it. The short final chunk must clear the tail too.
			for i := range held.Len() {
				if !reflect.NewAt(reflect.TypeFor[T](), held.Index(i)).Elem().IsZero() {
					t.Fatalf("returned scratch retains value at %d", i)
				}
			}
		})
	}
}

func TestPointerBatchFitsByteLimit(t *testing.T) {
	values := []string{"ab", "c", ""}
	strings := make([]*string, len(values))
	bytes := make([]*[]byte, len(values))
	for i := range values {
		strings[i] = &values[i]
		b := []byte(values[i])
		bytes[i] = &b
	}
	for _, tc := range []struct {
		limit uint64
		want  bool
	}{{0, false}, {2, false}, {3, true}, {4, true}, {1<<32 - 1, true}} {
		for _, rows := range []sparse.Array{makeArrayFromSlice(strings), makeArrayFromSlice(bytes)} {
			if got := pointerBatchFitsByteLimit(rows, tc.limit); got != tc.want {
				t.Fatalf("limit %d: got %t, want %t", tc.limit, got, tc.want)
			}
		}
	}
	if !pointerBatchFitsByteLimit(sparse.Array{}, 0) || !pointerBatchFitsByteLimit(makeArrayFromSlice(strings[2:]), 0) {
		t.Fatal("empty payloads must fit a zero byte limit")
	}
}

func TestPointerLeafScratchLease(t *testing.T) {
	// One P makes a prematurely returned private pool entry observable to
	// the second writer while the first column still holds its input.
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	type row struct{ S *string }
	first, second := "first", "second"
	aRows, bRows := make([]row, 32), make([]row, 32)
	for i := range aRows {
		aRows[i].S = &first
		bRows[i].S = &second
	}
	a := NewGenericBuffer[row]()
	var out bytes.Buffer
	b := NewGenericWriter[row](&out)
	if _, err := b.Write(bRows); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	b.Reset(&out)
	entered := make(chan sparse.Array, 1)
	resume := make(chan struct{})
	done := make(chan error, 1)
	blocked := false
	a.base.columns[0] = &countingPointerColumn{ColumnBuffer: a.base.columns[0], beforeWrite: func(values sparse.Array) {
		if !blocked {
			blocked = true
			entered <- values
			<-resume
		}
	}}
	runtime.GC()
	go func() { _, err := a.Write(aRows); done <- err }()
	held := <-entered
	n, err := b.Write(bRows)
	if got := held.StringArray().Index(0); got != first {
		t.Errorf("in-flight pointer value changed: %q", got)
	}
	close(resume)
	if aerr := <-done; aerr != nil {
		t.Fatal(aerr)
	}
	if err != nil || n != len(bRows) {
		t.Fatal(n, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	got := make([]Value, len(aRows))
	if _, err := a.ColumnBuffers()[0].ReadValuesAt(got, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	for _, v := range got {
		if string(v.ByteArray()) != first {
			t.Fatalf("buffer value changed: %q", v.ByteArray())
		}
	}
	reader := NewGenericReader[row](bytes.NewReader(out.Bytes()))
	defer reader.Close()
	result := make([]row, len(bRows))
	if n, err := reader.Read(result); n != len(result) || (err != nil && err != io.EOF) {
		t.Fatal(n, err)
	}
	assertRowsEqual(t, bRows, result)
}

// A string field tagged as uuid must be parsed into the 16 bytes of the column,
// as the reflection writer does.
func TestGenericWriterUUIDString(t *testing.T) {
	type name string
	type nested struct {
		ID string `parquet:"id,uuid"`
	}
	type row struct {
		Required string   `parquet:"required,uuid"`
		Optional string   `parquet:"optional,uuid,optional"`
		Named    name     `parquet:"named,uuid,dict"`
		List     []string `parquet:"list,list" parquet-element:",uuid"`
		Nested   *nested  `parquet:"nested"`
	}

	const id = "f47ac10b-58cc-4372-a567-0e02b2c3d479"
	rows := []row{
		{
			Required: id,
			Optional: "F47AC10B-58CC-4372-A567-0E02B2C3D479",
			Named:    "{" + id + "}",
			List:     []string{"urn:uuid:" + id, "f47ac10b58cc4372a5670e02b2c3d479"},
			Nested:   &nested{ID: id},
		},
		{Required: id, Named: id},
	}

	columnValues := func(t *testing.T, file []byte) []Row {
		t.Helper()
		reader := NewReader(bytes.NewReader(file))
		defer reader.Close()
		values := make([]Row, reader.NumRows())
		if n, err := reader.ReadRows(values); n != len(values) || (err != nil && err != io.EOF) {
			t.Fatal(n, err)
		}
		return values
	}

	generic := new(bytes.Buffer)
	g := NewGenericWriter[row](generic)
	if _, err := g.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}

	reflection := new(bytes.Buffer)
	w := NewWriter(reflection, SchemaOf(row{}))
	for _, r := range rows {
		if err := w.Write(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	got, want := columnValues(t, generic.Bytes()), columnValues(t, reflection.Bytes())
	if !reflect.DeepEqual(got, want) {
		t.Errorf("column values mismatch:\ngot  %+v\nwant %+v", got, want)
	}

	// Map values are checked against the parsed bytes: the reflection writer
	// does not parse them, so it cannot be the reference here.
	t.Run("map value", func(t *testing.T) {
		type row struct {
			Map map[string]string `parquet:"map" parquet-value:",uuid"`
		}
		buffer := NewGenericBuffer[row]()
		if _, err := buffer.Write([]row{{Map: map[string]string{"k": id}}}); err != nil {
			t.Fatal(err)
		}
		values := make([]Value, 1)
		if _, err := buffer.ColumnBuffers()[1].ReadValuesAt(values, 0); err != nil && err != io.EOF {
			t.Fatal(err)
		}
		want := uuid.MustParse(id)
		if !bytes.Equal(values[0].ByteArray(), want[:]) {
			t.Errorf("got %x, want %x", values[0].ByteArray(), want[:])
		}
	})

	t.Run("empty", func(t *testing.T) {
		buffer := NewGenericBuffer[nested]()
		if _, err := buffer.Write([]nested{{}}); err != nil {
			t.Fatal(err)
		}
		values := make([]Value, 1)
		if _, err := buffer.ColumnBuffers()[0].ReadValuesAt(values, 0); err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if !bytes.Equal(values[0].ByteArray(), make([]byte, 16)) {
			t.Errorf("empty string: got %x, want the zero UUID", values[0].ByteArray())
		}
	})

	t.Run("invalid", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Error("writing an invalid UUID string did not panic")
			}
		}()
		NewGenericBuffer[nested]().Write([]nested{{ID: "not a uuid"}})
	})
}

// A time.Duration field has to be converted to the unit of its TIME column.
func TestGenericWriterDurationUnit(t *testing.T) {
	type nested struct {
		Millis time.Duration `parquet:"millis,time(millisecond)"`
	}
	type row struct {
		Millis   time.Duration     `parquet:"millis,time(millisecond)"`
		Micros   time.Duration     `parquet:"micros,time(microsecond)"`
		Nanos    time.Duration     `parquet:"nanos,time(nanosecond)"`
		Pointer  *time.Duration    `parquet:"pointer,time(millisecond)"`
		Optional time.Duration     `parquet:"optional,time(microsecond),optional"`
		List     []time.Duration   `parquet:"list,list" parquet-element:",time(millisecond)"`
		Nested   *nested           `parquet:"nested"`
		InMap    map[string]nested `parquet:"inmap"`
		Int32    int32             `parquet:"int32,time(millisecond)"`
		Int64    int64             `parquet:"int64,time(microsecond)"`
		// Named like the repeated group of a map, but not in one.
		KeyValue nested `parquet:"key_value"`
	}

	long := 25*time.Hour + time.Millisecond
	negative := -90 * time.Minute
	rows := []row{
		{long, long, long, &long, long, []time.Duration{long, negative}, &nested{long}, map[string]nested{"k": {long}}, 1, 2, nested{long}},
		{List: []time.Duration{}, InMap: map[string]nested{}},
		{negative, negative, negative, &negative, negative, []time.Duration{negative}, &nested{negative}, map[string]nested{"k": {negative}}, -1, -2, nested{negative}},
	}
	// Enough rows to take the batched path for pointers.
	for range 20 {
		rows = append(rows, rows[0])
	}

	file := new(bytes.Buffer)
	writer := NewGenericWriter[row](file)
	if _, err := writer.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := Read[row](bytes.NewReader(file.Bytes()), int64(file.Len()))
	if err != nil {
		t.Fatal(err)
	}
	assertRowsEqual(t, rows, got)

	reader := NewReader(bytes.NewReader(file.Bytes()))
	defer reader.Close()
	var first row
	if err := reader.Read(&first); err != nil {
		t.Fatal(err)
	}
	assertRowsEqual(t, rows[:1], []row{first})
}

// Reading a map value does not apply the TIME unit, so these are not converted
// and keep reading back as written.
func TestGenericWriterDurationMapValue(t *testing.T) {
	type row struct {
		Map map[string]time.Duration `parquet:"map" parquet-value:",time(microsecond)"`
	}
	rows := []row{{Map: map[string]time.Duration{"k": 90 * time.Minute}}}

	file := new(bytes.Buffer)
	writer := NewGenericWriter[row](file)
	if _, err := writer.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := Read[row](bytes.NewReader(file.Bytes()), int64(file.Len()))
	if err != nil {
		t.Fatal(err)
	}
	assertRowsEqual(t, rows, got)
}

// Writer.Write deconstructs rows on its own path, which has to convert a
// time.Duration to the unit of its TIME column as well.
func TestWriterWriteDurationUnit(t *testing.T) {
	type nested struct {
		Millis time.Duration `parquet:"millis,time(millisecond)"`
	}
	type row struct {
		Millis   time.Duration            `parquet:"millis,time(millisecond)"`
		Micros   time.Duration            `parquet:"micros,time(microsecond)"`
		Nanos    time.Duration            `parquet:"nanos,time(nanosecond)"`
		Pointer  *time.Duration           `parquet:"pointer,time(millisecond)"`
		Optional time.Duration            `parquet:"optional,time(microsecond),optional"`
		Nested   *nested                  `parquet:"nested"`
		InMap    map[string]nested        `parquet:"inmap"`
		MapValue map[string]time.Duration `parquet:"mapvalue" parquet-value:",time(microsecond)"`
		Int64    int64                    `parquet:"int64,time(microsecond)"`
	}

	long := 25*time.Hour + time.Millisecond
	negative := -90 * time.Minute
	rows := []row{
		{long, long, long, &long, long, &nested{long}, map[string]nested{"k": {long}}, map[string]time.Duration{"k": long}, 2},
		{negative, negative, negative, &negative, negative, &nested{negative}, map[string]nested{"k": {negative}}, map[string]time.Duration{"k": negative}, -2},
	}

	file := new(bytes.Buffer)
	writer := NewWriter(file, SchemaOf(row{}))
	for i := range rows {
		if err := writer.Write(&rows[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := Read[row](bytes.NewReader(file.Bytes()), int64(file.Len()))
	if err != nil {
		t.Fatal(err)
	}
	assertRowsEqual(t, rows, got)
}

// Writer.Write has to narrow 64-bit Go integers to INT32 columns as
// GenericWriter does.
func TestWriterWriteNarrowIntegers(t *testing.T) {
	type row struct {
		Int      int           `parquet:"int,int(32)"`
		Int64    int64         `parquet:"int64,int(16)"`
		Mixed    int64         `parquet:"mixed,uint(32)"`
		Uint     uint          `parquet:"uint,uint(8)"`
		Uint64   uint64        `parquet:"uint64,uint(32)"`
		Pointer  *int64        `parquet:"pointer,int(32)"`
		Optional uint64        `parquet:"optional,uint(16),optional"`
		List     []int64       `parquet:"list,list" parquet-element:",int(32)"`
		MapValue map[int]int64 `parquet:"mapvalue" parquet-key:",int(32)" parquet-value:",int(8)"`
	}

	low := int64(math.MinInt32)
	rows := []row{
		{-1, -2, math.MaxUint32, math.MaxUint8, math.MaxUint32, &low, math.MaxUint16, []int64{low, 0, math.MaxInt32}, map[int]int64{-7: -8}},
		{Int: math.MaxInt32, Int64: math.MaxInt16, List: []int64{}, MapValue: map[int]int64{}},
	}

	read := func(t *testing.T, file *bytes.Buffer) []row {
		got, err := Read[row](bytes.NewReader(file.Bytes()), int64(file.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	t.Run("Writer", func(t *testing.T) {
		file := new(bytes.Buffer)
		writer := NewWriter(file, SchemaOf(row{}))
		for i := range rows {
			if err := writer.Write(&rows[i]); err != nil {
				t.Fatal(err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		assertRowsEqual(t, rows, read(t, file))
	})

	t.Run("RowBuffer", func(t *testing.T) {
		buffer := NewRowBuffer[row]()
		if _, err := buffer.Write(rows); err != nil {
			t.Fatal(err)
		}
		file := new(bytes.Buffer)
		writer := NewGenericWriter[row](file)
		if _, err := writer.WriteRowGroup(buffer); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		assertRowsEqual(t, rows, read(t, file))
	})
}
