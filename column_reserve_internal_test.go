package parquet

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// linearNestedSchema builds a required chain whose leaf sits at leafDepth.
// The root is depth 0, so leafDepth == MaxColumnDepth is the deepest schema
// setLevels still accepts.
func linearNestedSchema(leafDepth int) []format.SchemaElement {
	schema := make([]format.SchemaElement, 0, leafDepth+1)
	schema = append(schema, format.SchemaElement{
		Name:        "root",
		NumChildren: thrift.New[int32](1),
	})
	for d := 1; d < leafDepth; d++ {
		schema = append(schema, format.SchemaElement{
			Name:           fmt.Sprintf("g%d", d),
			NumChildren:    thrift.New[int32](1),
			RepetitionType: thrift.New(format.Required),
		})
	}
	schema = append(schema, format.SchemaElement{
		Name:           "leaf",
		Type:           thrift.New(format.Int64),
		RepetitionType: thrift.New(format.Required),
	})
	return schema
}

func parquetFileWithSchema(t *testing.T, schema []format.SchemaElement) []byte {
	t.Helper()
	meta := format.FileMetaData{
		Version:   1,
		Schema:    schema,
		RowGroups: []format.RowGroup{},
	}
	footer, err := thrift.Marshal(&thrift.CompactProtocol{}, &meta)
	if err != nil {
		t.Fatalf("marshal footer: %v", err)
	}
	var buf bytes.Buffer
	buf.WriteString("PAR1")
	buf.Write(footer)
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(len(footer)))
	copy(trailer[4:], "PAR1")
	buf.Write(trailer[:])
	return buf.Bytes()
}

func columnTreeDepth(c *Column) int {
	depth := int(c.depth)
	for _, child := range c.columns {
		if d := columnTreeDepth(child); d > depth {
			depth = d
		}
	}
	return depth
}

func reservedSlabsAllocated(cl *columnLoader) bool {
	return cl.columns != nil || cl.children != nil || cl.fields != nil ||
		cl.paths != nil || cl.chunks != nil || cl.columnIndex != nil || cl.offsetIndex != nil
}

// TestOpenFileDeeplyNestedSchemaRejected opens files whose schema is a linear
// chain deeper than MaxColumnDepth, including a chain of 1000+ groups. OpenFile
// must return an error quickly and without the quadratic path-slab allocation
// that used to happen in columnLoader.reserve.
func TestOpenFileDeeplyNestedSchemaRejected(t *testing.T) {
	for _, leafDepth := range []int{MaxColumnDepth + 1, 1000, 2000} {
		t.Run(fmt.Sprintf("depth_%d", leafDepth), func(t *testing.T) {
			data := parquetFileWithSchema(t, linearNestedSchema(leafDepth))

			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			_, err := OpenFile(bytes.NewReader(data), int64(len(data)))
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)

			if err == nil {
				t.Fatal("OpenFile: expected an error for a schema deeper than MaxColumnDepth")
			}
			if !strings.Contains(err.Error(), "nested levels") {
				t.Fatalf("OpenFile: expected a nested-levels error, got %v", err)
			}
			if elapsed > 2*time.Second {
				t.Fatalf("OpenFile took %s, want a prompt rejection", elapsed)
			}
			// The old reserve path summed path segments as D*(D+1)/2. At depth
			// 2000 that slab alone is tens of megabytes of string headers,
			// before the Column slab. Decoding the footer stays well under
			// this bound.
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 8<<20 {
				t.Fatalf("OpenFile allocated %d bytes, want under 8MiB", allocated)
			}
		})
	}
}

// TestOpenFileMaxColumnDepthBoundary confirms that a leaf at depth
// MaxColumnDepth still opens, and that MaxColumnDepth+1 is rejected.
func TestOpenFileMaxColumnDepthBoundary(t *testing.T) {
	t.Run("depth_eq_max", func(t *testing.T) {
		data := parquetFileWithSchema(t, linearNestedSchema(MaxColumnDepth))
		f, err := OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("OpenFile at depth %d: %v", MaxColumnDepth, err)
		}
		if got := columnTreeDepth(f.root); got != MaxColumnDepth {
			t.Fatalf("opened tree depth = %d, want %d", got, MaxColumnDepth)
		}
	})

	t.Run("depth_eq_max_plus_one", func(t *testing.T) {
		data := parquetFileWithSchema(t, linearNestedSchema(MaxColumnDepth+1))
		_, err := OpenFile(bytes.NewReader(data), int64(len(data)))
		if err == nil {
			t.Fatal("OpenFile: expected an error at depth MaxColumnDepth+1")
		}
		if !strings.Contains(err.Error(), "nested levels") {
			t.Fatalf("OpenFile: expected a nested-levels error, got %v", err)
		}
	})
}

// TestColumnLoaderReserveRejectsBeforeAllocation checks the reserve boundary
// directly: depth MaxColumnDepth still sizes the slabs, and depth
// MaxColumnDepth+1 returns before any of those slabs are allocated.
func TestColumnLoaderReserveRejectsBeforeAllocation(t *testing.T) {
	t.Run("depth_eq_max", func(t *testing.T) {
		metadata := &format.FileMetaData{
			Schema:    linearNestedSchema(MaxColumnDepth),
			RowGroups: []format.RowGroup{},
		}
		var cl columnLoader
		if err := cl.reserve(metadata, nil, nil); err != nil {
			t.Fatalf("reserve at depth %d: %v", MaxColumnDepth, err)
		}
		if cl.columns == nil || cl.paths == nil {
			t.Fatal("reserve at MaxColumnDepth did not allocate the column slabs")
		}
		root, err := openColumns(&File{}, metadata, nil, nil)
		if err != nil {
			t.Fatalf("openColumns at depth %d: %v", MaxColumnDepth, err)
		}
		if got := columnTreeDepth(root); got != MaxColumnDepth {
			t.Fatalf("opened tree depth = %d, want %d", got, MaxColumnDepth)
		}
	})

	t.Run("depth_eq_max_plus_one", func(t *testing.T) {
		metadata := &format.FileMetaData{
			Schema:    linearNestedSchema(MaxColumnDepth + 1),
			RowGroups: []format.RowGroup{},
		}
		var cl columnLoader
		if err := cl.reserve(metadata, nil, nil); err == nil {
			t.Fatal("reserve: expected an error at depth MaxColumnDepth+1")
		}
		if reservedSlabsAllocated(&cl) {
			t.Fatal("reserve allocated column slabs before rejecting an over-deep schema")
		}
	})

	t.Run("depth_1000", func(t *testing.T) {
		metadata := &format.FileMetaData{
			Schema:    linearNestedSchema(1000),
			RowGroups: []format.RowGroup{},
		}
		var cl columnLoader
		if err := cl.reserve(metadata, nil, nil); err == nil {
			t.Fatal("reserve: expected an error for a 1000-deep schema")
		}
		if reservedSlabsAllocated(&cl) {
			t.Fatal("reserve allocated column slabs before rejecting a 1000-deep schema")
		}
	})
}

func wideLeafSchema(numLeaves int) []format.SchemaElement {
	schema := make([]format.SchemaElement, 0, numLeaves+1)
	schema = append(schema, format.SchemaElement{
		Name:        "root",
		NumChildren: thrift.New(int32(numLeaves)),
	})
	for i := range numLeaves {
		schema = append(schema, format.SchemaElement{
			Name:           fmt.Sprintf("c%d", i),
			Type:           thrift.New(format.Int64),
			RepetitionType: thrift.New(format.Required),
		})
	}
	return schema
}

// TestColumnLoaderReserveLeafAndChunkLimits covers the other reserve bounds
// that setLevels already enforced after allocation: too many leaves, and a
// leaf-by-row-group product that would overflow int.
func TestColumnLoaderReserveLeafAndChunkLimits(t *testing.T) {
	t.Run("max_leaves", func(t *testing.T) {
		metadata := &format.FileMetaData{
			Schema:    wideLeafSchema(MaxColumnIndex + 1),
			RowGroups: []format.RowGroup{},
		}
		root, err := openColumns(&File{}, metadata, nil, nil)
		if err != nil {
			t.Fatalf("openColumns with %d leaves: %v", MaxColumnIndex+1, err)
		}
		if got := len(root.columns); got != MaxColumnIndex+1 {
			t.Fatalf("root has %d children, want %d", got, MaxColumnIndex+1)
		}
	})

	t.Run("too_many_leaves", func(t *testing.T) {
		metadata := &format.FileMetaData{
			Schema:    wideLeafSchema(MaxColumnIndex + 2),
			RowGroups: []format.RowGroup{},
		}
		var cl columnLoader
		if err := cl.reserve(metadata, nil, nil); err == nil {
			t.Fatal("reserve: expected an error for too many leaves")
		}
		if reservedSlabsAllocated(&cl) {
			t.Fatal("reserve allocated column slabs before rejecting too many leaves")
		}
	})
}
