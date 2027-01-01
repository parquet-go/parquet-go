package parquet_test

import (
	"errors"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go"
)

func TestTransformRowReader(t *testing.T) {
	rows := []parquet.Row{
		{parquet.Int64Value(0)},
		{parquet.Int64Value(1)},
		{parquet.Int64Value(2)},
		{parquet.Int64Value(3)},
		{parquet.Int64Value(4)},
	}

	want := []parquet.Row{
		{parquet.Int64Value(0), parquet.Int64Value(0).Level(0, 0, 1)},
		{parquet.Int64Value(1), parquet.Int64Value(2).Level(0, 0, 1)},
		{parquet.Int64Value(2), parquet.Int64Value(4).Level(0, 0, 1)},
		{parquet.Int64Value(3), parquet.Int64Value(6).Level(0, 0, 1)},
		{parquet.Int64Value(4), parquet.Int64Value(8).Level(0, 0, 1)},
	}

	reader := parquet.TransformRowReader(&bufferedRows{rows: rows},
		func(dst, src parquet.Row) (parquet.Row, error) {
			dst = append(dst, src[0])
			dst = append(dst, parquet.Int64Value(2*src[0].Int64()).Level(0, 0, 1))
			return dst, nil
		},
	)

	writer := &bufferedRows{}
	_, err := parquet.CopyRows(writer, reader)
	if err != nil {
		t.Fatal(err)
	}

	assertEqualRows(t, want, writer.rows)
}

func TestTransformRowWriter(t *testing.T) {
	rows := []parquet.Row{
		{parquet.Int64Value(0)},
		{parquet.Int64Value(1)},
		{parquet.Int64Value(2)},
		{parquet.Int64Value(3)},
		{parquet.Int64Value(4)},
	}

	want := []parquet.Row{
		{parquet.Int64Value(1)},
		{parquet.Int64Value(3)},
	}

	buffer := &bufferedRows{}
	writer := parquet.TransformRowWriter(buffer,
		func(dst, src parquet.Row) (parquet.Row, error) {
			if (src[0].Int64() % 2) != 0 {
				dst = append(dst, src[0])
			}
			return dst, nil
		},
	)

	reader := &bufferedRows{rows: rows}
	_, err := parquet.CopyRows(writer, reader)
	if err != nil {
		t.Fatal(err)
	}

	assertEqualRows(t, want, buffer.rows)
}

func TestTransformRowWriterShortWrite(t *testing.T) {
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
				{parquet.Int64Value(0)},
				{parquet.Int64Value(1)},
				{parquet.Int64Value(2)},
				{parquet.Int64Value(3)},
			}

			output := &limitedRowWriter{limit: 1, err: test.err}
			writer := parquet.TransformRowWriter(output,
				func(dst, src parquet.Row) (parquet.Row, error) {
					if (src[0].Int64() % 2) != 0 {
						dst = append(dst, src[0])
					}
					return dst, nil
				},
			)

			// Row 1 is written, rows 0 and 2 are skipped, row 3 is not written.
			n, err := writer.WriteRows(rows)
			if n != 3 || !errors.Is(err, test.want) {
				t.Fatalf("WriteRows returned (%d, %v), want (3, %v)", n, err, test.want)
			}
			assertEqualRows(t, rows[1:2], output.rows)
		})
	}
}

func TestTransformRowReaderSkipsRows(t *testing.T) {
	rows := []parquet.Row{
		{parquet.Int64Value(0)},
		{parquet.Int64Value(1)},
		{parquet.Int64Value(2)},
		{parquet.Int64Value(3)},
		{parquet.Int64Value(4)},
	}

	want := []parquet.Row{
		{parquet.Int64Value(1)},
		{parquet.Int64Value(3)},
	}

	// A batch size of one covers calls where every row read so far is skipped.
	for _, batchSize := range []int{1, 2, 10} {
		reader := parquet.TransformRowReader(&bufferedRows{rows: rows},
			func(dst, src parquet.Row) (parquet.Row, error) {
				if (src[0].Int64() % 2) != 0 {
					dst = append(dst, src[0])
				}
				return dst, nil
			},
		)

		var got []parquet.Row
		buf := make([]parquet.Row, batchSize)
		for {
			n, err := reader.ReadRows(buf)
			for _, row := range buf[:n] {
				got = append(got, row.Clone())
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}

		assertEqualRows(t, want, got)
	}
}
