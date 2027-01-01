package parquet_test

import (
	"cmp"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestDedupeRowReader(t *testing.T) {
	type Row struct {
		Value int32 `parquet:"value"`
	}

	rows := make([]Row, 1000)
	for i := range rows {
		rows[i].Value = int32(i / 3)
	}

	dedupeMap := make(map[Row]struct{}, len(rows))
	for _, row := range rows {
		dedupeMap[row] = struct{}{}
	}

	dedupeRows := make([]Row, 0, len(dedupeMap))
	for row := range dedupeMap {
		dedupeRows = append(dedupeRows, row)
	}

	slices.SortFunc(dedupeRows, func(a, b Row) int {
		return cmp.Compare(a.Value, b.Value)
	})

	buffer1 := parquet.NewRowBuffer[Row]()
	buffer1.Write(rows)

	buffer1Rows := buffer1.Rows()
	defer buffer1Rows.Close()

	buffer2 := parquet.NewRowBuffer[Row]()

	_, err := parquet.CopyRows(buffer2,
		parquet.DedupeRowReader(buffer1Rows,
			buffer1.Schema().Comparator(parquet.Ascending("value")),
		),
	)
	if err != nil {
		t.Fatal(err)
	}

	reader := parquet.NewGenericRowGroupReader[Row](buffer2)
	defer reader.Close()

	n, _ := reader.Read(rows)
	assertRowsEqual(t, dedupeRows, rows[:n])
}

func TestDedupeRowWriter(t *testing.T) {
	type Row struct {
		Value int32 `parquet:"value"`
	}

	rows := make([]Row, 1000)
	for i := range rows {
		rows[i].Value = int32(i / 3)
	}

	dedupeMap := make(map[Row]struct{}, len(rows))
	for _, row := range rows {
		dedupeMap[row] = struct{}{}
	}

	dedupeRows := make([]Row, 0, len(dedupeMap))
	for row := range dedupeMap {
		dedupeRows = append(dedupeRows, row)
	}

	slices.SortFunc(dedupeRows, func(a, b Row) int {
		return cmp.Compare(a.Value, b.Value)
	})

	buffer1 := parquet.NewRowBuffer[Row]()
	buffer1.Write(rows)

	buffer1Rows := buffer1.Rows()
	defer buffer1Rows.Close()

	buffer2 := parquet.NewRowBuffer[Row]()

	_, err := parquet.CopyRows(
		parquet.DedupeRowWriter(buffer2,
			buffer1.Schema().Comparator(parquet.Ascending("value")),
		),
		buffer1Rows,
	)
	if err != nil {
		t.Fatal(err)
	}

	reader := parquet.NewGenericRowGroupReader[Row](buffer2)
	defer reader.Close()

	n, _ := reader.Read(rows)
	assertRowsEqual(t, dedupeRows, rows[:n])
}

// limitedRowWriter accepts limit rows, then stops and returns err.
type limitedRowWriter struct {
	bufferedRows
	limit int
	err   error
}

func (w *limitedRowWriter) WriteRows(rows []parquet.Row) (int, error) {
	n := min(len(rows), w.limit)
	w.limit -= n
	w.bufferedRows.WriteRows(rows[:n])
	if n < len(rows) {
		return n, w.err
	}
	return n, nil
}

func TestDedupeRowWriterShortWrite(t *testing.T) {
	errWrite := errors.New("write failed")

	for _, test := range []struct {
		scenario string
		err      error
		want     error
	}{
		{scenario: "without error", err: nil, want: io.ErrShortWrite},
		{scenario: "with error", err: errWrite, want: errWrite},
	} {
		t.Run(test.scenario, func(t *testing.T) {
			rows := []parquet.Row{
				{parquet.Int64Value(1)},
				{parquet.Int64Value(1)},
				{parquet.Int64Value(2)},
				{parquet.Int64Value(2)},
				{parquet.Int64Value(3)},
			}

			output := &limitedRowWriter{limit: 1, err: test.err}
			writer := parquet.DedupeRowWriter(output, func(a, b parquet.Row) int {
				return cmp.Compare(a[0].Int64(), b[0].Int64())
			})

			// Only the first unique row is written, both copies are consumed.
			n, err := writer.WriteRows(rows)
			if n != 2 || !errors.Is(err, test.want) {
				t.Fatalf("WriteRows returned (%d, %v), want (2, %v)", n, err, test.want)
			}

			// Rows that were not written must not count as seen.
			output.limit = len(rows)
			if n, err := writer.WriteRows(rows[n:]); n != 3 || err != nil {
				t.Fatalf("WriteRows returned (%d, %v), want (3, nil)", n, err)
			}
			assertEqualRows(t, []parquet.Row{rows[0], rows[2], rows[4]}, output.rows)
		})
	}
}
