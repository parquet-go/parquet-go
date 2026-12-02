package parquet

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"runtime"
	"strings"
	"testing"
)

// bytesAllocated reports heap bytes allocated by fn. The function runs once
// first so one-time runtime setup is not charged to the measurement.
func bytesAllocated(fn func()) uint64 {
	fn()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestModuleLengthPrefix(t *testing.T) {
	key := bytes.Repeat([]byte{0x5a}, 16)
	aad := []byte("module-aad")

	gcmEmpty, err := encryptModule(key, aad, nil)
	if err != nil {
		t.Fatal(err)
	}
	gcmHello, err := encryptModule(key, aad, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	ctrEmpty, err := encryptCTRPage(key, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctrMidPlain := bytes.Repeat([]byte{0x7}, (encNonceSize+encTagSize-1)-encNonceSize)
	ctrMid, err := encryptCTRPage(key, ctrMidPlain)
	if err != nil {
		t.Fatal(err)
	}
	ctrHello, err := encryptCTRPage(key, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}

	// A declared length of this size is larger than the bytes that follow the
	// prefix, and larger than the allocation bound below.
	const over = 4 << 20

	prefix := func(length uint32, extra int) []byte {
		buf := make([]byte, 4+extra)
		binary.LittleEndian.PutUint32(buf[:4], length)
		return buf
	}

	type moduleKind int
	const (
		kindGCM moduleKind = iota
		kindCTRPage
		kindCTRPrefix
	)

	tests := []struct {
		name       string
		kind       moduleKind
		in         []byte
		want       []byte
		wantErr    bool
		errText    string
		allocBound uint64
	}{
		{name: "truncated_0", kind: kindGCM, in: nil, wantErr: true},
		{name: "truncated_1", kind: kindGCM, in: []byte{0x01}, wantErr: true},
		{name: "truncated_2", kind: kindGCM, in: []byte{0x01, 0x00}, wantErr: true},
		{name: "truncated_3", kind: kindGCM, in: []byte{0x01, 0x00, 0x00}, wantErr: true},
		{name: "gcm_length_0", kind: kindGCM, in: prefix(0, 0), wantErr: true, errText: "too short"},
		{name: "gcm_below_nonce_tag", kind: kindGCM, in: prefix(encNonceSize+encTagSize-1, encNonceSize+encTagSize-1), wantErr: true, errText: "too short"},
		{name: "gcm_minimum", kind: kindGCM, in: gcmEmpty, want: []byte{}},
		{name: "gcm_round_trip", kind: kindGCM, in: gcmHello, want: []byte("hello")},
		{name: "gcm_over_remaining", kind: kindGCM, in: prefix(over, 8), wantErr: true, errText: "exceeds remaining input", allocBound: 1 << 20},
		{name: "gcm_near_max_uint32", kind: kindGCM, in: prefix(math.MaxUint32, 8), wantErr: true, errText: "exceeds remaining input", allocBound: 1 << 20},
		{name: "ctr_length_0", kind: kindCTRPrefix, in: prefix(0, 0), wantErr: true, errText: "too short"},
		{name: "ctr_below_nonce", kind: kindCTRPrefix, in: prefix(encNonceSize-1, encNonceSize-1), wantErr: true, errText: "too short"},
		{name: "ctr_below_nonce_tag", kind: kindCTRPrefix, in: ctrMid, want: ctrMidPlain},
		{name: "ctr_minimum", kind: kindCTRPrefix, in: ctrEmpty, want: []byte{}},
		{name: "ctr_round_trip", kind: kindCTRPrefix, in: ctrHello, want: []byte("hello")},
		{name: "ctr_over_remaining", kind: kindCTRPrefix, in: prefix(over, 8), wantErr: true, errText: "exceeds remaining input", allocBound: 1 << 20},
		{name: "ctr_near_max_uint32", kind: kindCTRPrefix, in: prefix(math.MaxUint32, 8), wantErr: true, errText: "exceeds remaining input", allocBound: 1 << 20},
		{name: "ctr_page_round_trip", kind: kindCTRPage, in: ctrHello, want: []byte("hello")},
		{name: "ctr_page_minimum", kind: kindCTRPage, in: ctrEmpty, want: []byte{}},
		{name: "ctr_page_over_remaining", kind: kindCTRPage, in: ctrHello, wantErr: true, errText: "exceeds remaining input", allocBound: 1 << 20},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var got []byte
			var gotErr error
			read := func() {
				r := bytes.NewReader(test.in)
				switch test.kind {
				case kindGCM:
					if test.wantErr {
						_, gotErr = readEnvelope(r)
						return
					}
					got, gotErr = readDecryptedEnvelopeFrom(r, key, aad)
				case kindCTRPrefix:
					env, err := readCTREnvelope(r)
					if test.wantErr {
						gotErr = err
						return
					}
					if err != nil {
						gotErr = err
						return
					}
					got, gotErr = decryptCTRPage(key, env)
				case kindCTRPage:
					size := int32(len(test.in))
					if test.wantErr {
						size = over
					}
					got, gotErr = readDecryptedCTRPage(r, key, size, 0)
				}
			}
			if test.allocBound == 0 {
				read()
			} else {
				alloc := bytesAllocated(read)
				if alloc > test.allocBound {
					t.Fatalf("allocated %d bytes, bound %d", alloc, test.allocBound)
				}
			}
			if test.wantErr {
				if gotErr == nil {
					t.Fatal("expected an error")
				}
				if test.errText != "" && !strings.Contains(gotErr.Error(), test.errText) {
					t.Fatalf("error %q, want it to contain %q", gotErr, test.errText)
				}
				return
			}
			if gotErr != nil {
				t.Fatal(gotErr)
			}
			if !bytes.Equal(got, test.want) {
				t.Fatalf("plaintext = %q, want %q", got, test.want)
			}
		})
	}
}

func TestOversizedModuleLeavesBodyUnread(t *testing.T) {
	buf := make([]byte, 4+8)
	binary.LittleEndian.PutUint32(buf[:4], math.MaxUint32)
	r := bytes.NewReader(buf)
	if _, err := readEnvelope(r); err == nil {
		t.Fatal("gcm length was accepted")
	}
	if got, want := r.Len(), 8; got != want {
		t.Fatalf("gcm unread = %d, want %d", got, want)
	}
	r.Reset(buf)
	if _, err := readCTREnvelope(r); err == nil {
		t.Fatal("ctr length was accepted")
	}
	if got, want := r.Len(), 8; got != want {
		t.Fatalf("ctr unread = %d, want %d", got, want)
	}
	r.Reset(buf)
	if _, err := readDecryptedCTRPage(r, bytes.Repeat([]byte{1}, 16), 4<<20, 0); err == nil {
		t.Fatal("ctr page size was accepted")
	}
	if got, want := r.Len(), len(buf); got != want {
		t.Fatalf("ctr page unread = %d, want %d", got, want)
	}
}

func TestDecryptModuleLengthDoesNotPanic(t *testing.T) {
	key := bytes.Repeat([]byte{0x11}, 16)
	lengths := []uint32{
		0,
		1,
		encNonceSize + encTagSize - 1,
		0x7FFFFFFC,
		0x7FFFFFFF,
		math.MaxUint32,
	}
	for _, n := range lengths {
		env := make([]byte, 8)
		binary.LittleEndian.PutUint32(env[:4], n)
		func() {
			defer func() {
				if recover() != nil {
					t.Errorf("module length %d panicked", n)
				}
			}()
			if _, err := decryptModule(key, nil, env); err == nil {
				t.Errorf("module length %d was accepted", n)
			}
		}()
	}
}

func TestReadEnvelopeUnbounded(t *testing.T) {
	key := bytes.Repeat([]byte{0x5a}, 16)
	aad := []byte("module-aad")
	// readerOnly exposes neither Len nor Seek, so the declared length has
	// no upper bound other than what the stream returns.
	payload := make([]byte, 4+8)
	binary.LittleEndian.PutUint32(payload[:4], math.MaxUint32)
	var gotErr error
	alloc := bytesAllocated(func() {
		_, gotErr = readEnvelope(readerOnly{bytes.NewReader(payload)})
	})
	if gotErr == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(gotErr.Error(), "exceeds remaining input") && !strings.Contains(gotErr.Error(), "too large") {
		t.Fatalf("error %q", gotErr)
	}
	if alloc > 1<<20 {
		t.Fatalf("allocated %d bytes", alloc)
	}

	gcm, err := encryptModule(key, aad, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	ctr, err := encryptCTRPage(key, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := readDecryptedEnvelopeFrom(readerOnly{bytes.NewReader(gcm)}, key, aad)
	if err != nil || string(plain) != "hello" {
		t.Fatalf("gcm unbounded round trip = %q, %v", plain, err)
	}
	env, err := readCTREnvelope(readerOnly{bytes.NewReader(ctr)})
	if err != nil {
		t.Fatal(err)
	}
	plain, err = decryptCTRPage(key, env)
	if err != nil || string(plain) != "hello" {
		t.Fatalf("ctr unbounded round trip = %q, %v", plain, err)
	}

	// Larger than the growth chunk, so the body is assembled from several reads.
	big := bytes.Repeat([]byte("x"), 5000)
	gcmBig, err := encryptModule(key, aad, big)
	if err != nil {
		t.Fatal(err)
	}
	plain, err = readDecryptedEnvelopeFrom(readerOnly{bytes.NewReader(gcmBig)}, key, aad)
	if err != nil || !bytes.Equal(plain, big) {
		t.Fatalf("gcm unbounded large round trip: %v len=%d", err, len(plain))
	}
	ctrBig, err := encryptCTRPage(key, big)
	if err != nil {
		t.Fatal(err)
	}
	env, err = readCTREnvelope(readerOnly{bytes.NewReader(ctrBig)})
	if err != nil {
		t.Fatal(err)
	}
	plain, err = decryptCTRPage(key, env)
	if err != nil || !bytes.Equal(plain, big) {
		t.Fatalf("ctr unbounded large round trip: %v len=%d", err, len(plain))
	}
}

type readerOnly struct{ r io.Reader }

func (r readerOnly) Read(p []byte) (int, error) { return r.r.Read(p) }

func TestEncryptedFileOversizedModuleLength(t *testing.T) {
	key := bytes.Repeat([]byte{0x44}, 16)
	rows := []schemeRow{{Name: "alpha", Value: 1}, {Name: "beta", Value: 2}}
	keys := schemeKeys{footer: key}

	for _, algo := range []struct {
		name string
		alg  EncryptionAlgorithmType
	}{
		{name: "AES_GCM_V1", alg: AES_GCM_V1},
		{name: "AES_GCM_CTR_V1", alg: AES_GCM_CTR_V1},
	} {
		t.Run(algo.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewGenericWriter[schemeRow](&buf, WithEncryption(&EncryptionConfig{
				FooterKey:       key,
				Algorithm:       algo.alg,
				EncryptedFooter: true,
				FileIdentifier:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
			}))
			if _, err := w.Write(rows); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			good := append([]byte(nil), buf.Bytes()...)
			warm := openSchemeBytes(t, good, keys)
			readAllSchemePages(t, warm)

			f := openSchemeBytes(t, good, keys)
			meta := f.metadata.RowGroups[0].Columns[0].MetaData
			off := meta.DictionaryPageOffset
			if off == 0 {
				off = meta.DataPageOffset
			}
			if off <= 0 || int(off)+4 > len(good) {
				t.Fatalf("page offset %d", off)
			}
			corrupt := append([]byte(nil), good...)
			binary.LittleEndian.PutUint32(corrupt[off:], 4<<20)

			opened, err := OpenFile(bytes.NewReader(corrupt), int64(len(corrupt)), WithDecryption(keys))
			if err != nil {
				t.Fatal(err)
			}
			var readErr error
			alloc := bytesAllocated(func() {
				_, readErr = opened.RowGroups()[0].ColumnChunks()[0].Pages().ReadPage()
			})
			if readErr == nil {
				t.Fatal("oversized module length was accepted")
			}
			if alloc > 1<<20 {
				t.Fatalf("allocated %d bytes", alloc)
			}
		})
	}
}

func BenchmarkReadEnvelope(b *testing.B) {
	key := bytes.Repeat([]byte{0x5a}, 16)
	aad := []byte("module-aad")
	plain := bytes.Repeat([]byte("page-body-"), 6400) // 64 KiB
	env, err := encryptModule(key, aad, plain)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(plain)))
	b.ReportAllocs()
	for b.Loop() {
		got, err := readEnvelope(bytes.NewReader(env))
		if err != nil || len(got) != len(env) {
			b.Fatalf("len=%d err=%v", len(got), err)
		}
	}
}

func BenchmarkDecryptModule(b *testing.B) {
	key := bytes.Repeat([]byte{0x5a}, 16)
	aad := []byte("module-aad")
	plain := bytes.Repeat([]byte("page-body-"), 6400)
	env, err := encryptModule(key, aad, plain)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(plain)))
	b.ReportAllocs()
	for b.Loop() {
		got, err := decryptModule(key, aad, env)
		if err != nil || len(got) != len(plain) {
			b.Fatalf("len=%d err=%v", len(got), err)
		}
	}
}

func BenchmarkReadDecryptedCTRPage(b *testing.B) {
	key := bytes.Repeat([]byte{0x5a}, 16)
	plain := bytes.Repeat([]byte("page-body-"), 6400)
	env, err := encryptCTRPage(key, plain)
	if err != nil {
		b.Fatal(err)
	}
	sum := int32(0)
	b.SetBytes(int64(len(plain)))
	b.ReportAllocs()
	for b.Loop() {
		got, err := readDecryptedCTRPage(bytes.NewReader(env), key, int32(len(env)), sum)
		if err != nil || len(got) != len(plain) {
			b.Fatalf("len=%d err=%v", len(got), err)
		}
	}
}

func BenchmarkEncryptedColumnRead(b *testing.B) {
	key := bytes.Repeat([]byte{0x5a}, 16)
	rows := make([]schemeRow, 4000)
	for i := range rows {
		rows[i] = schemeRow{Name: []string{"alpha", "beta", "gamma"}[i%3], Value: int64(i)}
	}
	keys := schemeKeys{footer: key}
	for _, algo := range []struct {
		name string
		alg  EncryptionAlgorithmType
	}{
		{name: "AES_GCM_V1", alg: AES_GCM_V1},
		{name: "AES_GCM_CTR_V1", alg: AES_GCM_CTR_V1},
	} {
		b.Run(algo.name, func(b *testing.B) {
			var buf bytes.Buffer
			w := NewGenericWriter[schemeRow](&buf, WithEncryption(&EncryptionConfig{
				FooterKey:       key,
				Algorithm:       algo.alg,
				EncryptedFooter: true,
				FileIdentifier:  []byte{1, 2, 3, 4, 5, 6, 7, 8},
			}))
			if _, err := w.Write(rows); err != nil {
				b.Fatal(err)
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
			data := buf.Bytes()
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				f, err := OpenFile(bytes.NewReader(data), int64(len(data)), WithDecryption(keys))
				if err != nil {
					b.Fatal(err)
				}
				var n int64
				for _, rg := range f.RowGroups() {
					for _, chunk := range rg.ColumnChunks() {
						pages := chunk.Pages()
						for {
							page, err := pages.ReadPage()
							if err == io.EOF {
								break
							}
							if err != nil {
								b.Fatal(err)
							}
							n += page.NumRows()
							Release(page)
						}
					}
				}
				if n == 0 {
					b.Fatal("read no rows")
				}
			}
		})
	}
}

func TestSectionLimit(t *testing.T) {
	data := bytes.Repeat([]byte{0x11}, 100)
	tests := []struct {
		name     string
		sectionN int64
		fileSize int64
		read     int
		want     int64
	}{
		{name: "empty section", sectionN: 0, fileSize: 0, want: 0},
		{name: "unread section", sectionN: 100, fileSize: 100, want: 100},
		{name: "one byte read", sectionN: 100, fileSize: 100, read: 1, want: 99},
		{name: "many bytes read", sectionN: 100, fileSize: 100, read: 40, want: 60},
		{name: "file shorter than section", sectionN: 100, fileSize: 30, want: 30},
		{name: "section shorter than file", sectionN: 25, fileSize: 100, want: 25},
		{name: "file shorter after a read", sectionN: 100, fileSize: 30, read: 10, want: 20},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			section := io.NewSectionReader(bytes.NewReader(data), 0, test.sectionN)
			rbuf := bufio.NewReaderSize(section, 8)
			if test.read > 0 {
				buf := make([]byte, test.read)
				if _, err := io.ReadFull(rbuf, buf); err != nil {
					t.Fatal(err)
				}
			}
			if got := sectionLimit(rbuf, section, 0, test.fileSize); got != test.want {
				t.Fatalf("sectionLimit = %d, want %d", got, test.want)
			}
		})
	}
}

func TestReadPageBodyOversizedCTR(t *testing.T) {
	raw := bytes.Repeat([]byte{0xab}, 64)
	section := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
	rbuf := bufio.NewReader(section)
	d := &filePagesDecryptionState{
		ctrPages: true,
		key:      bytes.Repeat([]byte{1}, 16),
	}
	limit := sectionLimit(rbuf, section, 0, int64(len(raw)))
	var gotErr error
	alloc := bytesAllocated(func() {
		_, gotErr = d.readPageBody(rbuf, limit, dataPageBodyModule, 4<<20, 0)
	})
	if gotErr == nil {
		t.Fatal("oversized CTR page was accepted")
	}
	if !strings.Contains(gotErr.Error(), "exceeds remaining input") {
		t.Fatalf("error %q", gotErr)
	}
	if alloc > 1<<20 {
		t.Fatalf("allocated %d bytes", alloc)
	}
}

func readAllSchemePages(t *testing.T, f *File) {
	t.Helper()
	for _, rg := range f.RowGroups() {
		for _, chunk := range rg.ColumnChunks() {
			pages := chunk.Pages()
			for {
				page, err := pages.ReadPage()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				Release(page)
			}
		}
	}
}
