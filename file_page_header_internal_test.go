package parquet

import (
	"bytes"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

func TestFilePagesClearsPlainHeaderBetweenPages(t *testing.T) {
	var pages FilePages
	first, err := thrift.Marshal(&pages.protocol, format.PageHeader{
		Type:                 format.DictionaryPage,
		CRC:                  42,
		DictionaryPageHeader: thrift.New(format.DictionaryPageHeader{NumValues: 1}),
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := thrift.Marshal(&pages.protocol, format.PageHeader{
		Type:           format.DataPage,
		DataPageHeader: thrift.New(format.DataPageHeader{NumValues: 2}),
	})
	if err != nil {
		t.Fatal(err)
	}
	pages.decoder.Reset(pages.protocol.NewReader(bytes.NewReader(append(first, second...))))

	header, err := pages.decodePlainPageHeader()
	if err != nil || header.CRC != 42 || !header.DictionaryPageHeader.Valid {
		t.Fatalf("first header = %+v, error %v", header, err)
	}
	header, err = pages.decodePlainPageHeader()
	if err != nil || header.CRC != 0 || header.DictionaryPageHeader.Valid || !header.DataPageHeader.Valid {
		t.Fatalf("second header = %+v, error %v", header, err)
	}
}
