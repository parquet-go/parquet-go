package parquet

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

func TestWriterOffsetIndexUnencodedByteArraySizes(t *testing.T) {
	type record struct {
		Plain *string `parquet:"plain,optional"`
		Dict  *string `parquet:"dict,optional,dict"`
		Fixed [2]byte `parquet:"fixed"`
	}
	a, accent, emoji, chinese, empty, b := "a", "é", "🙂", "中文", "", "b"
	groups := [][][]*string{
		{{&a, &accent, &a}, {nil, nil}, {&emoji, &empty}},
		{{&chinese, &chinese}, {nil, &b}, {&empty}},
	}
	wantSizes := [][]int64{{4, 0, 4}, {12, 1, 0}}

	var encoded bytes.Buffer
	writer := NewGenericWriter[record](&encoded)
	var allRows []record
	for _, pages := range groups {
		for _, values := range pages {
			rows := make([]record, 0, len(values))
			for _, value := range values {
				rows = append(rows, record{Plain: value, Dict: value, Fixed: [2]byte{'o', 'k'}})
			}
			if _, err := writer.Write(rows); err != nil {
				t.Fatal(err)
			}
			for _, column := range writer.ColumnWriters() {
				if err := column.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			allRows = append(allRows, rows...)
		}
		if err := writer.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	check := func(t *testing.T, output *bytes.Buffer, wantPageSizes [][]int64) *File {
		t.Helper()
		file, err := OpenFile(bytes.NewReader(output.Bytes()), int64(output.Len()))
		if err != nil {
			t.Fatal(err)
		}
		gotRows, err := Read[record](bytes.NewReader(output.Bytes()), int64(output.Len()))
		if err != nil || !reflect.DeepEqual(gotRows, allRows) {
			t.Fatalf("round trip returned %d rows, want %d: %v", len(gotRows), len(allRows), err)
		}
		if got := len(file.Metadata().RowGroups); got != len(groups) {
			t.Fatalf("got %d row groups, want %d", got, len(groups))
		}
		for g, group := range file.Metadata().RowGroups {
			for col, chunk := range group.Columns {
				name := chunk.MetaData.PathInSchema[0]
				index := file.OffsetIndexes()[g*len(group.Columns)+col]
				if len(index.PageLocations) != len(groups[g]) {
					t.Fatalf("row group %d column %s: got %d page locations, want %d", g, name, len(index.PageLocations), len(groups[g]))
				}
				var firstRow int64
				for page, location := range index.PageLocations {
					if location.FirstRowIndex != firstRow {
						t.Errorf("row group %d column %s page %d: first row = %d, want %d", g, name, page, location.FirstRowIndex, firstRow)
					}
					firstRow += int64(len(groups[g][page]))
				}
				got := index.UnencodedByteArrayDataBytes
				if chunk.MetaData.Type != format.ByteArray {
					if got != nil {
						t.Errorf("row group %d column %s: got byte sizes %v, want unset", g, name, got)
					}
					continue
				}
				want := wantPageSizes[g]
				if !slices.Equal(got, want) || want == nil && got != nil {
					t.Errorf("row group %d column %s: got byte sizes %#v, want %#v", g, name, got, want)
				}
				var total int64
				for _, size := range wantSizes[g] {
					total += size
				}
				if got := chunk.MetaData.SizeStatistics.UnencodedByteArrayDataBytes; got != total {
					t.Errorf("row group %d column %s: chunk byte size = %d, want %d", g, name, got, total)
				}
			}
		}
		return file
	}
	source := check(t, &encoded, wantSizes)

	// A source written without optional per-page byte counts still has page locations.
	for i := range len(source.Metadata().RowGroups[1].Columns) {
		source.OffsetIndexes()[len(source.Metadata().RowGroups[0].Columns)+i].UnencodedByteArrayDataBytes = nil
	}
	before := copyPathCounter.Load()
	var copied bytes.Buffer
	copyWriter := NewGenericWriter[record](&copied)
	for _, group := range source.RowGroups() {
		if _, err := copyWriter.WriteRowGroup(group); err != nil {
			t.Fatal(err)
		}
	}
	if err := copyWriter.Close(); err != nil {
		t.Fatal(err)
	}
	if got := copyPathCounter.Load() - before; got != 6 {
		t.Fatalf("expected all six column chunks to be copied verbatim, got %d", got)
	}
	check(t, &copied, [][]int64{wantSizes[0], nil})
}

func TestWriterStatistics(t *testing.T) {
	type Record struct {
		ID       int64    `parquet:"id"`
		Name     string   `parquet:"name"`
		Email    *string  `parquet:"email,optional"`
		Tags     []string `parquet:"tags,list"`
		Metadata *string  `parquet:"metadata,optional"`
	}

	email1 := "alice@example.com"
	email2 := "bob@example.com"
	metadata1 := "meta1"

	records := []Record{
		{ID: 1, Name: "Alice", Email: &email1, Tags: []string{"tag1", "tag2"}, Metadata: &metadata1},
		{ID: 2, Name: "Bob", Email: &email2, Tags: []string{"tag3"}, Metadata: nil},
		{ID: 3, Name: "Charlie", Email: nil, Tags: nil, Metadata: nil},
		{ID: 4, Name: "Dave", Email: nil, Tags: []string{"tag4", "tag5", "tag6"}, Metadata: nil},
	}

	buf := new(bytes.Buffer)
	w := NewWriter(buf,
		BloomFilters(SplitBlockFilter(10, "name")),
	)

	for _, record := range records {
		if err := w.Write(&record); err != nil {
			t.Fatal(err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}

	metadata := f.Metadata()
	if len(metadata.RowGroups) != 1 {
		t.Fatalf("expected 1 row group, got %d", len(metadata.RowGroups))
	}

	rowGroup := metadata.RowGroups[0]
	columns := rowGroup.Columns

	type expectedStats struct {
		unencodedBytes        int64
		bloomFilterLength     int32
		defLevelHistogram     []int64
		repLevelHistogram     []int64
		colIndexDefLevelCount int
		colIndexRepLevelCount int
	}

	expected := map[string]expectedStats{
		"id": {},
		"name": {
			unencodedBytes:    19, // "Alice"(5) + "Bob"(3) + "Charlie"(7) + "Dave"(4)
			bloomFilterLength: 47,
		},
		"email": {
			unencodedBytes:        32,            // "alice@example.com"(17) + "bob@example.com"(15)
			defLevelHistogram:     []int64{2, 2}, // 2 nulls, 2 values
			colIndexDefLevelCount: 2,             // 1 page * (maxDefinitionLevel + 1)
		},
		"tags list element": {
			unencodedBytes:        24,            // "tag1"(4) + "tag2"(4) + "tag3"(4) + "tag4"(4) + "tag5"(4) + "tag6"(4)
			defLevelHistogram:     []int64{1, 6}, // 1 null list, 6 elements
			repLevelHistogram:     []int64{4, 3}, // 4 first elements, 3 repeated elements
			colIndexDefLevelCount: 2,             // 1 page * (maxDefinitionLevel + 1)
			colIndexRepLevelCount: 2,             // 1 page * (maxRepetitionLevel + 1)
		},
		"metadata": {
			unencodedBytes:        5,             // "meta1"(5)
			defLevelHistogram:     []int64{3, 1}, // 3 nulls, 1 value
			colIndexDefLevelCount: 2,             // 1 page * (maxDefinitionLevel + 1)
		},
	}

	for _, col := range columns {
		pathStr := ""
		for j, part := range col.MetaData.PathInSchema {
			if j > 0 {
				pathStr += " "
			}
			pathStr += string(part)
		}

		exp, ok := expected[pathStr]
		if !ok {
			t.Errorf("unexpected column: %s", pathStr)
			continue
		}

		if col.MetaData.Type == format.ByteArray {
			if got := col.MetaData.SizeStatistics.UnencodedByteArrayDataBytes; got != exp.unencodedBytes {
				t.Errorf("column %s: UnencodedByteArrayDataBytes = %d, want %d", pathStr, got, exp.unencodedBytes)
			}
		}

		if exp.bloomFilterLength > 0 {
			if got := col.MetaData.BloomFilterLength; got != exp.bloomFilterLength {
				t.Errorf("column %s: BloomFilterLength = %d, want %d", pathStr, got, exp.bloomFilterLength)
			}
		}

		if exp.defLevelHistogram != nil {
			got := col.MetaData.SizeStatistics.DefinitionLevelHistogram
			if len(got) != len(exp.defLevelHistogram) {
				t.Errorf("column %s: DefinitionLevelHistogram length = %d, want %d", pathStr, len(got), len(exp.defLevelHistogram))
			} else {
				for j, want := range exp.defLevelHistogram {
					if got[j] != want {
						t.Errorf("column %s: DefinitionLevelHistogram[%d] = %d, want %d", pathStr, j, got[j], want)
					}
				}
			}
		}

		if exp.repLevelHistogram != nil {
			got := col.MetaData.SizeStatistics.RepetitionLevelHistogram
			if len(got) != len(exp.repLevelHistogram) {
				t.Errorf("column %s: RepetitionLevelHistogram length = %d, want %d", pathStr, len(got), len(exp.repLevelHistogram))
			} else {
				for j, want := range exp.repLevelHistogram {
					if got[j] != want {
						t.Errorf("column %s: RepetitionLevelHistogram[%d] = %d, want %d", pathStr, j, got[j], want)
					}
				}
			}
		}
	}

	columnIndexes := f.ColumnIndexes()
	for i, colIdx := range columnIndexes {
		if i >= len(columns) {
			break
		}
		col := columns[i]
		pathStr := ""
		for j, part := range col.MetaData.PathInSchema {
			if j > 0 {
				pathStr += " "
			}
			pathStr += string(part)
		}

		exp, ok := expected[pathStr]
		if !ok {
			continue
		}

		if exp.colIndexDefLevelCount > 0 {
			if got := len(colIdx.DefinitionLevelHistogram); got != exp.colIndexDefLevelCount {
				t.Errorf("column %s: ColumnIndex.DefinitionLevelHistogram length = %d, want %d", pathStr, got, exp.colIndexDefLevelCount)
			}
		}

		if exp.colIndexRepLevelCount > 0 {
			if got := len(colIdx.RepetitionLevelHistogram); got != exp.colIndexRepLevelCount {
				t.Errorf("column %s: ColumnIndex.RepetitionLevelHistogram length = %d, want %d", pathStr, got, exp.colIndexRepLevelCount)
			}
		}
	}
}

func TestBloomFilterCompression(t *testing.T) {
	type Record struct {
		Name string `parquet:"name"`
	}

	records := []Record{
		{Name: "Alice"},
		{Name: "Bob"},
		{Name: "Charlie"},
	}

	buf := new(bytes.Buffer)
	w := NewWriter(buf,
		BloomFilters(SplitBlockFilter(10, "name")),
		BloomFilterCompression(&Gzip),
	)
	for _, r := range records {
		if err := w.Write(&r); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify the bloom filter header has GZip compression set.
	f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	rgs := f.RowGroups()
	if len(rgs) == 0 {
		t.Fatal("expected at least one row group")
	}
	cols := rgs[0].ColumnChunks()
	var bf BloomFilter
	for _, col := range cols {
		if col.Column() == 0 {
			bf = col.BloomFilter()
			break
		}
	}
	if bf == nil {
		t.Fatal("expected bloom filter for column 0")
	}

	// All inserted names should be found.
	for _, r := range records {
		ok, err := bf.Check(ValueOf(r.Name))
		if err != nil {
			t.Fatalf("Check(%q): %v", r.Name, err)
		}
		if !ok {
			t.Errorf("Check(%q) = false, want true", r.Name)
		}
	}

	// A value that was not inserted should (very likely) not be found.
	ok, err := bf.Check(ValueOf("NotInserted"))
	if err != nil {
		t.Fatalf("Check(NotInserted): %v", err)
	}
	if ok {
		t.Log("Check(NotInserted) = true (false positive, acceptable)")
	}

	// Verify the header compression type by re-reading it raw.
	col0MetaData := f.Metadata().RowGroups[0].Columns[0].MetaData
	offset := col0MetaData.BloomFilterOffset
	section := io.NewSectionReader(bytes.NewReader(buf.Bytes()), offset, int64(buf.Len())-offset)
	var header format.BloomFilterHeader
	compact := thrift.CompactProtocol{}
	if err := thrift.NewDecoder(compact.NewReader(section)).Decode(&header); err != nil {
		t.Fatalf("decoding bloom filter header: %v", err)
	}
	if _, ok := header.Compression.Value.(*format.BloomFilterGzip); !ok {
		t.Errorf("expected GZip compression in bloom filter header, got %+v", header.Compression)
	}
}

// TestStatsV1 tests that the StatsV1 option causes the deprecated Min/Max
// statistics fields to be written in column chunk metadata.
func TestStatsV1(t *testing.T) {
	type Record struct {
		ID   int64  `parquet:"id"`
		Name string `parquet:"name"`
	}

	records := []Record{
		{ID: 1, Name: "Alice"},
		{ID: 2, Name: "Bob"},
		{ID: 3, Name: "Charlie"},
	}

	// Test without DeprecatedDataPageStatistics - deprecated fields should be nil
	t.Run("without DeprecatedDataPageStatistics", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := NewWriter(buf)

		for _, record := range records {
			if err := w.Write(&record); err != nil {
				t.Fatal(err)
			}
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}

		metadata := f.Metadata()
		for _, col := range metadata.RowGroups[0].Columns {
			stats := col.MetaData.Statistics
			// MinValue and MaxValue should be set
			if stats.MinValue == nil || stats.MaxValue == nil {
				t.Errorf("MinValue or MaxValue is nil for column %v", col.MetaData.PathInSchema)
			}
			// Deprecated Min and Max should be nil (not set by default)
			if stats.Min != nil || stats.Max != nil {
				t.Errorf("deprecated Min or Max should be nil for column %v when DeprecatedDataPageStatistics is disabled", col.MetaData.PathInSchema)
			}
		}
	})

	// Test with DeprecatedDataPageStatistics - deprecated fields should be populated
	t.Run("with DeprecatedDataPageStatistics", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := NewWriter(buf, DeprecatedDataPageStatistics(true))

		for _, record := range records {
			if err := w.Write(&record); err != nil {
				t.Fatal(err)
			}
		}

		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}

		metadata := f.Metadata()
		for _, col := range metadata.RowGroups[0].Columns {
			stats := col.MetaData.Statistics
			// MinValue and MaxValue should be set
			if stats.MinValue == nil || stats.MaxValue == nil {
				t.Errorf("MinValue or MaxValue is nil for column %v", col.MetaData.PathInSchema)
			}
			// Deprecated Min and Max should also be set
			if stats.Min == nil || stats.Max == nil {
				t.Errorf("deprecated Min or Max is nil for column %v when DeprecatedDataPageStatistics is enabled", col.MetaData.PathInSchema)
			}
			// The values should match
			if !bytes.Equal(stats.Min, stats.MinValue) {
				t.Errorf("Min != MinValue for column %v: %v != %v", col.MetaData.PathInSchema, stats.Min, stats.MinValue)
			}
			if !bytes.Equal(stats.Max, stats.MaxValue) {
				t.Errorf("Max != MaxValue for column %v: %v != %v", col.MetaData.PathInSchema, stats.Max, stats.MaxValue)
			}
		}

		// Verify specific values for the ID column (int64)
		idCol := metadata.RowGroups[0].Columns[0]
		idStats := idCol.MetaData.Statistics
		expectedMinID := int64(1)
		expectedMaxID := int64(3)

		gotMinID := int64(binary.LittleEndian.Uint64(idStats.MinValue))
		gotMaxID := int64(binary.LittleEndian.Uint64(idStats.MaxValue))

		if gotMinID != expectedMinID {
			t.Errorf("ID MinValue = %d, want %d", gotMinID, expectedMinID)
		}
		if gotMaxID != expectedMaxID {
			t.Errorf("ID MaxValue = %d, want %d", gotMaxID, expectedMaxID)
		}

		// Verify the deprecated fields have the same values
		gotMinIDDeprecated := int64(binary.LittleEndian.Uint64(idStats.Min))
		gotMaxIDDeprecated := int64(binary.LittleEndian.Uint64(idStats.Max))

		if gotMinIDDeprecated != expectedMinID {
			t.Errorf("ID Min (deprecated) = %d, want %d", gotMinIDDeprecated, expectedMinID)
		}
		if gotMaxIDDeprecated != expectedMaxID {
			t.Errorf("ID Max (deprecated) = %d, want %d", gotMaxIDDeprecated, expectedMaxID)
		}

		// Verify specific values for the Name column (string)
		nameCol := metadata.RowGroups[0].Columns[1]
		nameStats := nameCol.MetaData.Statistics
		expectedMinName := "Alice"
		expectedMaxName := "Charlie"

		if string(nameStats.MinValue) != expectedMinName {
			t.Errorf("Name MinValue = %q, want %q", string(nameStats.MinValue), expectedMinName)
		}
		if string(nameStats.MaxValue) != expectedMaxName {
			t.Errorf("Name MaxValue = %q, want %q", string(nameStats.MaxValue), expectedMaxName)
		}

		// Verify the deprecated fields have the same values
		if string(nameStats.Min) != expectedMinName {
			t.Errorf("Name Min (deprecated) = %q, want %q", string(nameStats.Min), expectedMinName)
		}
		if string(nameStats.Max) != expectedMaxName {
			t.Errorf("Name Max (deprecated) = %q, want %q", string(nameStats.Max), expectedMaxName)
		}
	})
}

func BenchmarkLevelHistogram(b *testing.B) {
	prng := rand.New(rand.NewSource(0))
	levels := make([]byte, 100_000)
	for i := range levels {
		levels[i] = byte(prng.Intn(4))
	}

	const maxLevel byte = 3

	b.Run("current", func(b *testing.B) {
		columnHistogram := make([]int64, maxLevel+1)
		var pageHistograms []int64

		b.ResetTimer()
		for b.Loop() {
			clear(columnHistogram)
			pageHistograms = pageHistograms[:0]

			accumulateLevelHistogram(columnHistogram, levels)
			pageHistograms = appendPageLevelHistogram(pageHistograms, levels, maxLevel)
		}
	})

	b.Run("optimized", func(b *testing.B) {
		columnHistogram := make([]int64, maxLevel+1)
		var pageHistograms []int64

		b.ResetTimer()
		for b.Loop() {
			clear(columnHistogram)
			pageHistograms = pageHistograms[:0]

			pageHistograms = accumulateAndAppendPageLevelHistogram(
				columnHistogram,
				pageHistograms,
				levels,
				maxLevel,
			)
		}
	})
}

func TestSkipPageStatistics(t *testing.T) {
	type Record struct {
		ID   int             `parquet:"id"`
		Name string          `parquet:"name"`
		Blob json.RawMessage `parquet:"blob,json,zstd"`
	}

	// Lot of repetition, ensure it compresses well.
	exampleJSON := []byte(`{"hellohello":"worldworldworldworldworldworldworldworldworldworldworldworld"}`)

	var records []Record
	for i := range 100 {
		records = append(records, Record{ID: i, Name: "Alice", Blob: exampleJSON})
	}

	writeAndOpen := func(t *testing.T, opts ...WriterOption) *File {
		t.Helper()
		buf := new(bytes.Buffer)
		w := NewWriter(buf, opts...)
		for _, r := range records {
			if err := w.Write(&r); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err != nil {
			t.Fatal(err)
		}
		return f
	}

	columnStats := func(t *testing.T, f *File, colName string) format.Statistics {
		t.Helper()
		for _, col := range f.Metadata().RowGroups[0].Columns {
			if col.MetaData.PathInSchema[0] == colName {
				// Read the header from the file bytes directly.
				section := io.NewSectionReader(f, col.MetaData.DataPageOffset, col.MetaData.TotalCompressedSize)
				decoder := thrift.NewDecoder(new(thrift.CompactProtocol).NewReader(section))

				var hrd format.PageHeader
				if err := decoder.Decode(&hrd); err != nil {
					t.Fatal(err)
				}
				if !hrd.DataPageHeaderV2.Valid {
					t.Fatalf("column %q has invalid header", colName)
				}
				return hrd.DataPageHeaderV2.V.Statistics
			}
		}
		t.Fatalf("column %q not found", colName)
		return format.Statistics{}
	}

	hasPageStats := func(stats format.Statistics) bool {
		return stats.MinValue != nil && stats.MaxValue != nil
	}

	t.Run("default has stats on all columns", func(t *testing.T) {
		f := writeAndOpen(t)
		for _, col := range []string{"id", "name", "blob"} {
			if !hasPageStats(columnStats(t, f, col)) {
				t.Errorf("expected page statistics on column %q by default", col)
			}
		}
	})

	t.Run("skip single column", func(t *testing.T) {
		f := writeAndOpen(t, SkipPageStatistics("blob"))

		if !hasPageStats(columnStats(t, f, "id")) {
			t.Error("expected page statistics on column \"id\"")
		}
		if !hasPageStats(columnStats(t, f, "name")) {
			t.Error("expected page statistics on column \"name\"")
		}
		if hasPageStats(columnStats(t, f, "blob")) {
			t.Error("expected no page statistics on column \"blob\" (was in SkipPageStatistics)")
		}
	})

	t.Run("skip multiple columns", func(t *testing.T) {
		f := writeAndOpen(t,
			SkipPageStatistics("name"),
			SkipPageStatistics("blob"),
		)

		if !hasPageStats(columnStats(t, f, "id")) {
			t.Error("expected page statistics on column \"id\"")
		}
		if hasPageStats(columnStats(t, f, "name")) {
			t.Error("expected no page statistics on column \"name\"")
		}
		if hasPageStats(columnStats(t, f, "blob")) {
			t.Error("expected no page statistics on column \"blob\"")
		}
	})

	t.Run("DataPageStatistics false ignores skip list", func(t *testing.T) {
		f := writeAndOpen(t,
			DataPageStatistics(false),
			SkipPageStatistics("blob"),
		)

		// With DataPageStatistics disabled globally, no column should have stats.
		for _, col := range []string{"id", "name", "blob"} {
			if hasPageStats(columnStats(t, f, col)) {
				t.Errorf("expected no page statistics on column %q when DataPageStatistics is false", col)
			}
		}
	})

	t.Run("enable specific columns when stats globally disabled", func(t *testing.T) {
		f := writeAndOpen(t,
			DataPageStatistics(false),
			EnablePageStatistics("id"),
		)

		if !hasPageStats(columnStats(t, f, "id")) {
			t.Error("expected page statistics on column \"id\" (was in EnablePageStatistics)")
		}
		if hasPageStats(columnStats(t, f, "name")) {
			t.Error("expected no page statistics on column \"name\"")
		}
		if hasPageStats(columnStats(t, f, "blob")) {
			t.Error("expected no page statistics on column \"blob\"")
		}
	})

	t.Run("verify uncompressed JSON in file", func(t *testing.T) {
		for _, tt := range []struct {
			name   string
			opts   []WriterOption
			expect int
		}{
			{
				name:   "default",
				expect: 6,
			},
			{
				name:   "no page bounds",
				opts:   []WriterOption{SkipPageBounds("blob")},
				expect: 4,
			},
			{
				name:   "no page stats",
				opts:   []WriterOption{SkipPageStatistics("blob")},
				expect: 2,
			},
			{
				name:   "no page stats and no page bounds",
				opts:   []WriterOption{SkipPageBounds("blob"), SkipPageStatistics("blob")},
				expect: 0,
			},
		} {
			t.Run(tt.name, func(t *testing.T) {
				f := writeAndOpen(t, tt.opts...)

				fileBytes := make([]byte, f.Size())
				read, err := f.ReadAt(fileBytes, 0)
				if err != nil {
					t.Fatalf("failed to read file: %v", err)
				}
				if int64(read) != f.Size() {
					t.Fatalf("read %d bytes, expected %d", read, f.Size())
				}

				if n := bytes.Count(fileBytes, exampleJSON); n != tt.expect {
					t.Fatalf("expected %d uncompressed JSON values, got %d", tt.expect, n)
				}
			})
		}
	})
}
