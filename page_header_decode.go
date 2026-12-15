package parquet

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

const maxPageHeaderSkipDepth = 64

var errPageHeaderNestingTooDeep = errors.New("page header nesting depth exceeded")

// decodePageHeader decodes a Thrift Compact Protocol PageHeader directly into h
// without reflection or heap allocations. Page-level Statistics are skipped
// without allocating because FilePages never reads them.
func decodePageHeader(r *bufio.Reader, h *format.PageHeader) error {
	cr := compactPageHeaderReader{r: r}
	return cr.decodePageHeader(h)
}

type compactPageHeaderReader struct {
	r *bufio.Reader
}

func (c *compactPageHeaderReader) readByte(allowEOF bool) (byte, error) {
	b, err := c.r.ReadByte()
	if err == io.EOF && !allowEOF {
		return 0, io.ErrUnexpectedEOF
	}
	return b, err
}

func (c *compactPageHeaderReader) discard(n int) error {
	if n == 0 {
		return nil
	}
	_, err := c.r.Discard(n)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (c *compactPageHeaderReader) readUvarint() (uint64, error) {
	u, err := binary.ReadUvarint(c.r)
	if err == io.EOF {
		return 0, io.ErrUnexpectedEOF
	}
	return u, err
}

func (c *compactPageHeaderReader) readVarint() (int64, error) {
	v, err := binary.ReadVarint(c.r)
	if err == io.EOF {
		return 0, io.ErrUnexpectedEOF
	}
	return v, err
}

func (c *compactPageHeaderReader) readInt16() (int16, error) {
	v, err := c.readVarint()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt16 || v > math.MaxInt16 {
		return 0, fmt.Errorf("int16 varint out of range: %d", v)
	}
	return int16(v), nil
}

func (c *compactPageHeaderReader) readInt32() (int32, error) {
	v, err := c.readVarint()
	if err != nil {
		return 0, err
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, fmt.Errorf("int32 varint out of range: %d", v)
	}
	return int32(v), nil
}

func (c *compactPageHeaderReader) readLength(kind string) (int, error) {
	u, err := c.readUvarint()
	if err != nil {
		return 0, err
	}
	if u > math.MaxInt32 {
		return 0, fmt.Errorf("%s varint out of range: %d", kind, u)
	}
	return int(u), nil
}

func (c *compactPageHeaderReader) readField(lastFieldID int16, allowEOF bool) (int16, thrift.Type, error) {
	b, err := c.readByte(allowEOF)
	if err != nil {
		return 0, 0, err
	}
	if b == 0 {
		return 0, thrift.STOP, nil
	}
	typ := thrift.Type(b & 0x0f)
	if delta := b >> 4; delta != 0 {
		return lastFieldID + int16(delta), typ, nil
	}
	id, err := c.readInt16()
	if err != nil {
		return 0, 0, err
	}
	return id, typ, nil
}

func (c *compactPageHeaderReader) decodePageHeader(h *format.PageHeader) error {
	*h = format.PageHeader{}
	var (
		lastFieldID int16
		seen        uint8
		numFields   int
	)
	for {
		id, typ, err := c.readField(lastFieldID, numFields == 0)
		if err != nil {
			return err
		}
		if typ == thrift.STOP {
			break
		}
		lastFieldID = id
		numFields++

		if typ == thrift.I32 {
			v, err := c.readInt32()
			if err != nil {
				return err
			}
			switch id {
			case 1:
				h.Type = format.PageType(v)
				seen |= 1 << 1
			case 2:
				h.UncompressedPageSize = v
				seen |= 1 << 2
			case 3:
				h.CompressedPageSize = v
				seen |= 1 << 3
			case 4:
				h.CRC = v
			}
			continue
		}

		if typ == thrift.STRUCT {
			switch id {
			case 5:
				if err := c.decodeDataPageHeader(&h.DataPageHeader.V); err != nil {
					return err
				}
				h.DataPageHeader.Valid = true
				continue
			case 6:
				if err := c.skipStruct(1); err != nil {
					return err
				}
				h.IndexPageHeader.Valid = true
				continue
			case 7:
				if err := c.decodeDictionaryPageHeader(&h.DictionaryPageHeader.V); err != nil {
					return err
				}
				h.DictionaryPageHeader.Valid = true
				continue
			case 8:
				if err := c.decodeDataPageHeaderV2(&h.DataPageHeaderV2.V); err != nil {
					return err
				}
				h.DataPageHeaderV2.Valid = true
				continue
			}
		}

		if err := c.skip(typ, 1); err != nil {
			return err
		}
	}

	const requiredMask = (1 << 1) | (1 << 2) | (1 << 3)
	if seen&requiredMask != requiredMask {
		return missingRequiredI32Field(seen, requiredMask)
	}
	return nil
}

func (c *compactPageHeaderReader) decodeDataPageHeader(h *format.DataPageHeader) error {
	var (
		lastFieldID int16
		seen        uint8
	)
	for {
		id, typ, err := c.readField(lastFieldID, false)
		if err != nil {
			return err
		}
		if typ == thrift.STOP {
			break
		}
		lastFieldID = id

		if typ == thrift.I32 {
			v, err := c.readInt32()
			if err != nil {
				return err
			}
			switch id {
			case 1:
				h.NumValues = v
				seen |= 1 << 1
			case 2:
				h.Encoding = format.Encoding(v)
				seen |= 1 << 2
			case 3:
				h.DefinitionLevelEncoding = format.Encoding(v)
				seen |= 1 << 3
			case 4:
				h.RepetitionLevelEncoding = format.Encoding(v)
				seen |= 1 << 4
			}
			continue
		}

		// Field 5 (Statistics) and any unknown or type-mismatched fields are skipped.
		if err := c.skip(typ, 2); err != nil {
			return err
		}
	}

	const requiredMask = (1 << 1) | (1 << 2) | (1 << 3) | (1 << 4)
	if seen&requiredMask != requiredMask {
		return missingRequiredI32Field(seen, requiredMask)
	}
	return nil
}

func (c *compactPageHeaderReader) decodeDictionaryPageHeader(h *format.DictionaryPageHeader) error {
	var (
		lastFieldID int16
		seen        uint8
	)
	for {
		id, typ, err := c.readField(lastFieldID, false)
		if err != nil {
			return err
		}
		if typ == thrift.STOP {
			break
		}
		lastFieldID = id

		if typ == thrift.I32 {
			v, err := c.readInt32()
			if err != nil {
				return err
			}
			switch id {
			case 1:
				h.NumValues = v
				seen |= 1 << 1
			case 2:
				h.Encoding = format.Encoding(v)
				seen |= 1 << 2
			}
			continue
		}

		if id == 3 && (typ == thrift.TRUE || typ == thrift.FALSE) {
			h.IsSorted = typ == thrift.TRUE
			continue
		}

		if err := c.skip(typ, 2); err != nil {
			return err
		}
	}

	const requiredMask = (1 << 1) | (1 << 2)
	if seen&requiredMask != requiredMask {
		return missingRequiredI32Field(seen, requiredMask)
	}
	return nil
}

func (c *compactPageHeaderReader) decodeDataPageHeaderV2(h *format.DataPageHeaderV2) error {
	var (
		lastFieldID int16
		seen        uint8
	)
	for {
		id, typ, err := c.readField(lastFieldID, false)
		if err != nil {
			return err
		}
		if typ == thrift.STOP {
			break
		}
		lastFieldID = id

		if typ == thrift.I32 {
			v, err := c.readInt32()
			if err != nil {
				return err
			}
			switch id {
			case 1:
				h.NumValues = v
				seen |= 1 << 1
			case 2:
				h.NumNulls = v
				seen |= 1 << 2
			case 3:
				h.NumRows = v
				seen |= 1 << 3
			case 4:
				h.Encoding = format.Encoding(v)
				seen |= 1 << 4
			case 5:
				h.DefinitionLevelsByteLength = v
				seen |= 1 << 5
			case 6:
				h.RepetitionLevelsByteLength = v
				seen |= 1 << 6
			}
			continue
		}

		if id == 7 && (typ == thrift.TRUE || typ == thrift.FALSE) {
			h.IsCompressed = thrift.Null[bool]{V: typ == thrift.TRUE, Valid: true}
			continue
		}

		// Field 8 (Statistics) and any unknown or type-mismatched fields are skipped.
		if err := c.skip(typ, 2); err != nil {
			return err
		}
	}

	const requiredMask = (1 << 1) | (1 << 2) | (1 << 3) | (1 << 4) | (1 << 5) | (1 << 6)
	if seen&requiredMask != requiredMask {
		return missingRequiredI32Field(seen, requiredMask)
	}
	return nil
}

func missingRequiredI32Field(seen, requiredMask uint8) error {
	missing := requiredMask &^ seen
	for id := int16(1); id <= 7; id++ {
		if missing&(1<<uint(id)) != 0 {
			return &thrift.MissingField{Field: thrift.Field{ID: id, Type: thrift.I32}}
		}
	}
	return nil
}

func (c *compactPageHeaderReader) skip(typ thrift.Type, depth int) error {
	switch typ {
	case thrift.TRUE, thrift.FALSE:
		// Compact Protocol coalesces bool struct fields into the field header.
		return nil
	case thrift.I8:
		_, err := c.readByte(false)
		return err
	case thrift.I16:
		_, err := c.readInt16()
		return err
	case thrift.I32:
		_, err := c.readInt32()
		return err
	case thrift.I64:
		_, err := c.readVarint()
		return err
	case thrift.DOUBLE:
		return c.discard(8)
	case thrift.BINARY:
		n, err := c.readLength("length")
		if err != nil {
			return err
		}
		return c.discard(n)
	case thrift.LIST, thrift.SET:
		return c.skipList(depth)
	case thrift.MAP:
		return c.skipMap(depth)
	case thrift.STRUCT:
		return c.skipStruct(depth)
	case thrift.UUID:
		return c.discard(16)
	default:
		return fmt.Errorf("skipping unsupported thrift type %d", typ)
	}
}

func (c *compactPageHeaderReader) skipItem(typ thrift.Type, depth int) error {
	switch typ {
	case thrift.TRUE, thrift.FALSE:
		// Bool elements inside containers occupy one byte even in Compact Protocol.
		_, err := c.readByte(false)
		return err
	default:
		return c.skip(typ, depth)
	}
}

func (c *compactPageHeaderReader) skipList(depth int) error {
	if depth >= maxPageHeaderSkipDepth {
		return errPageHeaderNestingTooDeep
	}
	b, err := c.readByte(false)
	if err != nil {
		return err
	}
	size := int(b >> 4)
	elemType := thrift.Type(b & 0x0f)
	if size == 0x0f {
		size, err = c.readLength("list size")
		if err != nil {
			return err
		}
	}
	for range size {
		if err := c.skipItem(elemType, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (c *compactPageHeaderReader) skipMap(depth int) error {
	if depth >= maxPageHeaderSkipDepth {
		return errPageHeaderNestingTooDeep
	}
	size, err := c.readLength("map size")
	if err != nil {
		return err
	}
	if size == 0 {
		return nil
	}
	b, err := c.readByte(false)
	if err != nil {
		return err
	}
	keyType := thrift.Type(b >> 4)
	valType := thrift.Type(b & 0x0f)
	for range size {
		if err := c.skipItem(keyType, depth+1); err != nil {
			return err
		}
		if err := c.skipItem(valType, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (c *compactPageHeaderReader) skipStruct(depth int) error {
	if depth >= maxPageHeaderSkipDepth {
		return errPageHeaderNestingTooDeep
	}
	var lastFieldID int16
	for {
		id, typ, err := c.readField(lastFieldID, false)
		if err != nil {
			return err
		}
		if typ == thrift.STOP {
			return nil
		}
		lastFieldID = id
		if err := c.skip(typ, depth+1); err != nil {
			return err
		}
	}
}
