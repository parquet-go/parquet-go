package parquet

import (
	"os"
	"reflect"
	"testing"
)

func TestReaderConfigStructTags(t *testing.T) {
	schema := &SchemaConfig{StructTags: make([]StructTagOption, 0, 1)}
	first, second := DefaultReaderConfig(), DefaultReaderConfig()
	first.Apply(schema, StructTag(`parquet:"UserID"`, "ID"))
	second.Apply(schema, StructTag(`parquet:"OrderID"`, "ID"))
	if got := first.SchemaConfig.StructTags[0].StructTag.Get("parquet"); got != "UserID" {
		t.Errorf("first reader maps ID to %q, want UserID", got)
	}
}

func TestConfig(t *testing.T) {
	type RowType struct {
		Id        string
		FirstName string
		LastName  string
	}
	tcs := []struct {
		name string
		cfg  *WriterConfig
	}{
		{
			name: "Check MaxRowsPerRowGroup Coalesces",
			cfg: func() *WriterConfig {
				conf := DefaultWriterConfig()
				conf.MaxRowsPerRowGroup = 10
				return conf
			}(),
		},
		{
			name: "Check DataPageStatistics Coalesces",
			cfg: func() *WriterConfig {
				conf := DefaultWriterConfig()
				conf.DataPageStatistics = true
				return conf
			}(),
		},
	}
	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			writer := NewGenericWriter[RowType](os.Stdout, tc.cfg)
			if reflect.DeepEqual(tc.cfg, writer.base.config) {
				t.Fatalf("expected %+v, got %+v\n", tc.cfg, writer.base.config)
			}
		})
	}
}
