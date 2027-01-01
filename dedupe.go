package parquet

// DedupeRowReader constructs a row reader which drops duplicated consecutive
// rows, according to the comparator function passed as argument.
//
// If the underlying reader produces a sequence of rows sorted by the same
// comparison predicate, the output is guaranteed to produce unique rows only.
func DedupeRowReader(reader RowReader, compare func(Row, Row) int) RowReader {
	return &dedupeRowReader{reader: reader, compare: compare}
}

type dedupeRowReader struct {
	reader  RowReader
	compare func(Row, Row) int
	dedupe
}

func (d *dedupeRowReader) ReadRows(rows []Row) (int, error) {
	for {
		n, err := d.reader.ReadRows(rows)
		n = d.deduplicate(rows[:n], d.compare)

		if n > 0 || err != nil {
			return n, err
		}
	}
}

// DedupeRowWriter constructs a row writer which drops duplicated consecutive
// rows, according to the comparator function passed as argument.
//
// If the writer is given a sequence of rows sorted by the same comparison
// predicate, the output is guaranteed to contain unique rows only.
//
// WriteRows returns how many input rows were consumed, counting the dropped
// duplicates. Errors and short writes are reported like in FilterRowWriter.
func DedupeRowWriter(writer RowWriter, compare func(Row, Row) int) RowWriter {
	return &dedupeRowWriter{writer: writer, compare: compare}
}

type dedupeRowWriter struct {
	writer  RowWriter
	compare func(Row, Row) int
	lastRow Row
	rows    []Row
	index   []int // index in the input of each row in rows
}

func (d *dedupeRowWriter) WriteRows(rows []Row) (int, error) {
	// Unique rows are staged in a separate slice because we cannot modify the
	// rows slice received as argument to respect the RowWriter contract.
	defer func() {
		clear(d.rows)
		d.rows = d.rows[:0]
		d.index = d.index[:0]
	}()

	lastRow := d.lastRow
	for i, row := range rows {
		if len(lastRow) == 0 || d.compare(row, lastRow) != 0 {
			lastRow = row
			d.rows = append(d.rows, row)
			d.index = append(d.index, i)
		}
	}

	if len(d.rows) > 0 {
		n, err := writeFilteredRows(d.writer, d.rows)
		if n > 0 {
			d.lastRow = append(d.lastRow[:0], d.rows[n-1]...)
		}
		if err != nil {
			return consumedInputRows(len(rows), d.index, n), err
		}
	}

	// Return the number of rows received instead of the number of deduplicated
	// rows actually written to the underlying writer because we have to repsect
	// the RowWriter contract.
	return len(rows), nil
}

type dedupe struct {
	lastRow Row
	uniq    []Row
	dupe    []Row
}

func (d *dedupe) reset() {
	d.lastRow = d.lastRow[:0]
}

func (d *dedupe) deduplicate(rows []Row, compare func(Row, Row) int) int {
	defer func() {
		for i := range d.uniq {
			d.uniq[i] = Row{}
		}
		for i := range d.dupe {
			d.dupe[i] = Row{}
		}
		d.uniq = d.uniq[:0]
		d.dupe = d.dupe[:0]
	}()

	lastRow := d.lastRow

	for _, row := range rows {
		if len(lastRow) != 0 && compare(row, lastRow) == 0 {
			d.dupe = append(d.dupe, row)
		} else {
			lastRow = row
			d.uniq = append(d.uniq, row)
		}
	}

	rows = rows[:0]
	rows = append(rows, d.uniq...)
	rows = append(rows, d.dupe...)

	d.lastRow = append(d.lastRow[:0], lastRow...)
	return len(d.uniq)
}
