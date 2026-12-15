package parquet

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

func TestDecryptCTRPageMalformed(t *testing.T) {
	key := bytes.Repeat([]byte{0x11}, 16)
	plain := []byte("page-body")
	good, err := encryptCTRPage(key, plain)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decryptCTRPage(key, good); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("round trip = %q, %v", got, err)
	}
	empty, err := encryptCTRPage(key, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decryptCTRPage(key, empty); err != nil || len(got) != 0 {
		t.Fatalf("empty plaintext = %q, %v", got, err)
	}

	short := make([]byte, len(good)-1)
	copy(short, good)
	cases := [][]byte{
		nil,
		{},
		{1, 2, 3},
		{0, 0, 0, 0},
		append([]byte{11, 0, 0, 0}, bytes.Repeat([]byte{1}, 11)...),
		append([]byte{100, 0, 0, 0}, bytes.Repeat([]byte{1}, 16)...),
		{0xff, 0xff, 0xff, 0xff, 1, 2, 3, 4},
		short,
	}
	for _, env := range cases {
		if _, err := decryptCTRPage(key, env); err == nil {
			t.Fatalf("decrypt of %d-byte buffer succeeded", len(env))
		}
	}

	// The initial counter is 1. A counter of 0 does not recover the plaintext.
	nonce := good[4 : 4+encNonceSize]
	ciphertext := good[4+encNonceSize:]
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	var iv [aes.BlockSize]byte
	copy(iv[:encNonceSize], nonce)
	got := make([]byte, len(ciphertext))
	cipher.NewCTR(block, iv[:]).XORKeyStream(got, ciphertext)
	if bytes.Equal(got, plain) {
		t.Fatal("counter 0 recovered the plaintext")
	}
}

func TestReadDecryptedCTRPageBounds(t *testing.T) {
	key := bytes.Repeat([]byte{0x22}, 16)
	plain := []byte("bounded-page")
	env, err := encryptCTRPage(key, plain)
	if err != nil {
		t.Fatal(err)
	}
	sum := int32(crc32.ChecksumIEEE(env))
	got, err := readDecryptedCTRPage(bytes.NewReader(env), key, int32(len(env)), sum)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("bounded read = %q, %v", got, err)
	}
	// A zero checksum means the writer did not store one.
	if _, err := readDecryptedCTRPage(bytes.NewReader(env), key, int32(len(env)), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := readDecryptedCTRPage(bytes.NewReader(env), key, int32(len(env)), sum^1); err == nil {
		t.Fatal("checksum mismatch was accepted")
	}
	if _, err := readDecryptedCTRPage(bytes.NewReader(env[:len(env)-1]), key, int32(len(env)), sum); err == nil {
		t.Fatal("truncated read was accepted")
	}
	if _, err := readDecryptedCTRPage(bytes.NewReader(env), key, 15, 0); err == nil {
		t.Fatal("compressed size below the nonce was accepted")
	}
	mismatch := bytes.Clone(env)
	mismatch[0] ^= 0xff
	if _, err := readDecryptedCTRPage(bytes.NewReader(mismatch), key, int32(len(mismatch)), 0); err == nil {
		t.Fatal("length prefix that disagrees with the page size was accepted")
	}
}

func TestCTRFileModuleLayout(t *testing.T) {
	footerKey := bytes.Repeat([]byte{0x51}, 16)
	nameKey := bytes.Repeat([]byte{0x52}, 16)
	prefix := []byte("ctr-prefix")
	id := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	rows := make([]schemeRow, 24)
	for i := range rows {
		rows[i] = schemeRow{Name: []string{"alpha", "beta", "gamma"}[i%3], Value: int64(i)}
	}
	keys := schemeKeys{footer: footerKey, columns: map[string][]byte{"name": nameKey}}
	cfg := &EncryptionConfig{
		FooterKey:      footerKey,
		ColumnKeys:     keys.columns,
		Algorithm:      AES_GCM_CTR_V1,
		AadPrefix:      prefix,
		FileIdentifier: id,
	}

	t.Run("gcm file stays gcm", func(t *testing.T) {
		gcm := *cfg
		gcm.Algorithm = AES_GCM_V1
		gcm.EncryptedFooter = true
		var buf bytes.Buffer
		w := NewGenericWriter[schemeRow](&buf, WithEncryption(&gcm))
		if _, err := w.Write(rows[:1]); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		f := openSchemeBytes(t, buf.Bytes(), keys)
		if f.ctrPages {
			t.Fatal("AES_GCM_V1 file was marked as CTR")
		}
		algo := fileCryptoAlgorithm(t, buf.Bytes())
		if _, ok := algo.Value.(*format.AesGcmV1); !ok {
			t.Fatalf("algorithm = %T, want AesGcmV1", algo.Value)
		}
	})

	for _, encryptedFooter := range []bool{true, false} {
		t.Run(stringsBool(encryptedFooter), func(t *testing.T) {
			cfg := *cfg
			cfg.EncryptedFooter = encryptedFooter
			var buf bytes.Buffer
			w := NewGenericWriter[schemeRow](&buf,
				WithEncryption(&cfg),
				PageBufferSize(48),
				BloomFilters(SplitBlockFilter(10, "name")),
			)
			for i := range rows {
				if _, err := w.Write(rows[i : i+1]); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			data := buf.Bytes()
			f := openSchemeBytes(t, data, keys)
			if !f.ctrPages {
				t.Fatal("CTR file was not marked as CTR")
			}
			if f.legacyModules.Load() {
				t.Fatal("CTR file authenticated with the legacy AAD")
			}
			if !bytes.Equal(f.fileUnique, id) || !bytes.Equal(f.aadPrefix, prefix) {
				t.Fatalf("aad unique %x prefix %q", f.fileUnique, f.aadPrefix)
			}
			if encryptedFooter {
				v, ok := fileCryptoAlgorithm(t, data).Value.(*format.AesGcmCtrV1)
				if !ok || !bytes.Equal(v.AadFileUnique, id) || !bytes.Equal(v.AadPrefix, prefix) || v.SupplyAadPrefix {
					t.Fatalf("crypto algorithm = %+v", fileCryptoAlgorithm(t, data).Value)
				}
			} else {
				v, ok := f.Metadata().EncryptionAlgorithm.Value.(*format.AesGcmCtrV1)
				if !ok || !bytes.Equal(v.AadFileUnique, id) || !bytes.Equal(v.AadPrefix, prefix) {
					t.Fatalf("footer algorithm = %+v", f.Metadata().EncryptionAlgorithm.Value)
				}
				plain, sig := plaintextFooterAndSignature(t, data)
				aad := makeAAD(prefix, id, footerModule)
				ok, err := footerTagMatches(footerKey, sig[:encNonceSize], plain, aad, sig[encNonceSize:])
				if err != nil || !ok {
					t.Fatalf("footer signature: ok=%v err=%v", ok, err)
				}
			}

			name := &f.metadata.RowGroups[0].Columns[0]
			if name.MetaData.DictionaryPageOffset == 0 {
				t.Fatal("missing dictionary page")
			}
			dict := readFileRange(t, f, name.MetaData.DictionaryPageOffset, name.MetaData.DataPageOffset-name.MetaData.DictionaryPageOffset)
			hdrPlain := mustDecryptModule(t, nameKey, makeAAD(prefix, id, dictPageHeaderModule, 0, 0), dict)
			if _, err := decryptModule(nameKey, makeAAD(prefix, id, dictPageHeaderModule, 0, 0, 0), dict); err == nil {
				t.Fatal("dictionary page header authenticated with a page ordinal")
			}
			if _, err := decryptModule(nameKey, makeAAD(nil, id, dictPageHeaderModule, 0, 0), dict); err == nil {
				t.Fatal("dictionary page header authenticated without the AAD prefix")
			}
			var header format.PageHeader
			if err := thrift.Unmarshal(&thrift.CompactProtocol{}, hdrPlain, &header); err != nil {
				t.Fatal(err)
			}
			bodyOff := 4 + binary.LittleEndian.Uint32(dict[:4])
			assertCTRPage(t, nameKey, dict[bodyOff:], header.CompressedPageSize, header.CRC)

			// Dictionary data pages are small. The plain int64 column is the one
			// that spans multiple pages at this buffer size.
			oi, err := f.RowGroups()[0].ColumnChunks()[1].OffsetIndex()
			if err != nil || oi.NumPages() < 2 {
				t.Fatalf("value pages = %d, %v", pagesOf(oi), err)
			}
			for page := range oi.NumPages() {
				raw := readFileRange(t, f, oi.Offset(page), oi.CompressedPageSize(page))
				ordinals := []int16{0, 1, int16(page)}
				hdr := mustDecryptModule(t, footerKey, makeAAD(prefix, id, dataPageHeaderModule, ordinals...), raw)
				if page > 0 {
					wrong := []int16{0, 1, int16(page - 1)}
					if _, err := decryptModule(footerKey, makeAAD(prefix, id, dataPageHeaderModule, wrong...), raw); err == nil {
						t.Fatalf("page %d header authenticated with the previous ordinal", page)
					}
				}
				var pageHeader format.PageHeader
				if err := thrift.Unmarshal(&thrift.CompactProtocol{}, hdr, &pageHeader); err != nil {
					t.Fatal(err)
				}
				off := 4 + binary.LittleEndian.Uint32(raw[:4])
				assertCTRPage(t, footerKey, raw[off:], pageHeader.CompressedPageSize, pageHeader.CRC)
			}
			namePages, err := f.RowGroups()[0].ColumnChunks()[0].OffsetIndex()
			if err != nil || namePages.NumPages() < 1 {
				t.Fatalf("name pages = %d, %v", pagesOf(namePages), err)
			}
			nameRaw := readFileRange(t, f, namePages.Offset(0), namePages.CompressedPageSize(0))
			nameHdr := mustDecryptModule(t, nameKey, makeAAD(prefix, id, dataPageHeaderModule, 0, 0, 0), nameRaw)
			var nameHeader format.PageHeader
			if err := thrift.Unmarshal(&thrift.CompactProtocol{}, nameHdr, &nameHeader); err != nil {
				t.Fatal(err)
			}
			nameBody := 4 + binary.LittleEndian.Uint32(nameRaw[:4])
			assertCTRPage(t, nameKey, nameRaw[nameBody:], nameHeader.CompressedPageSize, nameHeader.CRC)

			colIdx := readFileRange(t, f, name.ColumnIndexOffset, int64(name.ColumnIndexLength))
			if _, err := decryptModule(nameKey, makeAAD(prefix, id, columnIndexModule, 0, 0), colIdx); err != nil {
				t.Fatalf("column index: %v", err)
			}
			offIdx := readFileRange(t, f, name.OffsetIndexOffset, int64(name.OffsetIndexLength))
			if _, err := decryptModule(nameKey, makeAAD(prefix, id, offsetIndexModule, 0, 0), offIdx); err != nil {
				t.Fatalf("offset index: %v", err)
			}
			if name.MetaData.BloomFilterOffset == 0 {
				t.Fatal("missing bloom filter")
			}
			bloom := readFileRange(t, f, name.MetaData.BloomFilterOffset, int64(name.MetaData.BloomFilterLength))
			if _, err := decryptModule(nameKey, makeAAD(prefix, id, bloomFilterHdrModule, 0, 0), bloom); err != nil {
				t.Fatalf("bloom filter header: %v", err)
			}
			bitsOff := 4 + binary.LittleEndian.Uint32(bloom[:4])
			if _, err := decryptModule(nameKey, makeAAD(prefix, id, bloomFilterBitsModule, 0, 0), bloom[bitsOff:]); err != nil {
				t.Fatalf("bloom filter bitset: %v", err)
			}
		})
	}
}

func pagesOf(oi OffsetIndex) int {
	if oi == nil {
		return 0
	}
	return oi.NumPages()
}

func stringsBool(encryptedFooter bool) string {
	if encryptedFooter {
		return "encrypted-footer"
	}
	return "plaintext-footer"
}

func fileCryptoAlgorithm(t *testing.T, data []byte) format.EncryptionAlgorithm {
	t.Helper()
	footerSize := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	footer := data[len(data)-8-int(footerSize) : len(data)-8]
	var crypto format.FileCryptoMetaData
	pr := (&thrift.CompactProtocol{}).NewReaderFromBytes(footer)
	if err := thrift.NewDecoder(pr).Decode(&crypto); err != nil {
		t.Fatal(err)
	}
	return crypto.EncryptionAlgorithm
}

func mustDecryptModule(t *testing.T, key, aad, envelope []byte) []byte {
	t.Helper()
	plain, err := decryptModule(key, aad, envelope)
	if err != nil {
		t.Fatal(err)
	}
	return plain
}

func assertCTRPage(t *testing.T, key, envelope []byte, compressedSize, pageCRC int32) {
	t.Helper()
	if int32(len(envelope)) < compressedSize {
		t.Fatalf("envelope %d bytes, compressed size %d", len(envelope), compressedSize)
	}
	envelope = envelope[:compressedSize]
	if _, err := decryptModule(key, nil, envelope); err == nil {
		t.Fatal("GCM decrypted a CTR page body")
	}
	plain, err := decryptCTRPage(key, envelope)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(plain)+4+encNonceSize, len(envelope); got != want {
		t.Fatalf("CTR envelope length = %d, plaintext+%d = %d", want, 4+encNonceSize, got)
	}
	if pageCRC != 0 {
		if sum := crc32.ChecksumIEEE(envelope); sum != uint32(pageCRC) {
			t.Fatalf("page checksum = %08x, header = %08x", sum, uint32(pageCRC))
		}
	}
	if _, err := readDecryptedCTRPage(bytes.NewReader(envelope), key, compressedSize, pageCRC); err != nil {
		t.Fatal(err)
	}
}
