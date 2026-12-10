package variant

import (
	"bytes"
	"testing"
)

// TestMetadataBuilderAppendToMatchesBuild is the invariant behind writers
// that keep only the encoded dictionary: AppendTo(nil) is the byte slice
// Build returns, for every dictionary shape those writers produce, and the
// slice does not alias the builder buffer.
func TestMetadataBuilderAppendToMatchesBuild(t *testing.T) {
	tests := []struct {
		name string
		keys []string
	}{
		{name: "empty"},
		{name: "one", keys: []string{"a"}},
		{name: "empty_string", keys: []string{""}},
		{name: "many_sorted", keys: []string{"a", "b", "c", "d", "e", "f", "g", "h"}},
		{name: "many_unsorted", keys: []string{"z", "m", "a", "b"}},
		{name: "sorted_with_empty_string", keys: []string{"", "a", "b"}},
		{name: "unsorted_with_empty_string", keys: []string{"a", ""}},
		{name: "duplicates", keys: []string{"b", "a", "b", "a", ""}},
		{name: "many_with_duplicates", keys: []string{"m", "a", "z", "a", "m"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b MetadataBuilder
			for _, key := range tt.keys {
				b.Add(key)
			}

			meta, encoded := b.Build()
			if got := b.AppendTo(nil); !bytes.Equal(got, encoded) {
				t.Fatalf("AppendTo(nil) = %x, Build encoded %x", got, encoded)
			}

			decoded, err := DecodeMetadata(encoded)
			if err != nil {
				t.Fatalf("DecodeMetadata(Build bytes): %v", err)
			}
			if !sameStrings(decoded.Strings, meta.Strings) || decoded.Sorted != meta.Sorted {
				t.Fatalf("decoded Build bytes = %+v, Metadata = %+v", decoded, meta)
			}
			wantStrings := uniqueKeys(tt.keys)
			if !sameStrings(meta.Strings, wantStrings) {
				t.Fatalf("Metadata.Strings = %q, want %q", meta.Strings, wantStrings)
			}
			if meta.Sorted != keysSorted(wantStrings) {
				t.Fatalf("Metadata.Sorted = %v, want %v for %q", meta.Sorted, keysSorted(wantStrings), wantStrings)
			}

			// Empty and non-empty destinations. A full prefix must grow;
			// a prefix with spare capacity is appended in place.
			full := make([]byte, 3)
			spare := make([]byte, 3, 64)
			copy(full, "pre")
			copy(spare, "pre")
			for _, prefix := range [][]byte{nil, []byte("pre"), full, spare} {
				before := append([]byte(nil), prefix...)
				got := b.AppendTo(prefix)
				if !bytes.Equal(got[:len(before)], before) {
					t.Fatalf("AppendTo overwrote prefix %q: %q", before, got[:len(before)])
				}
				if !bytes.Equal(got[len(before):], encoded) {
					t.Fatalf("AppendTo(%q) payload = %x, want %x", before, got[len(before):], encoded)
				}
			}

			// AppendTo does not mutate the builder: a later Build matches.
			again, againEncoded := b.Build()
			if !bytes.Equal(againEncoded, encoded) || again.Sorted != meta.Sorted || !sameStrings(again.Strings, meta.Strings) {
				t.Fatalf("Build after AppendTo = (%+v, %x), want (%+v, %x)", again, againEncoded, meta, encoded)
			}
			if extra := b.AppendTo(nil); !bytes.Equal(extra, encoded) {
				t.Fatalf("second AppendTo(nil) = %x, want %x", extra, encoded)
			}

			// The returned bytes outlive Reset. Writers retain them in column
			// values and in the slice Marshal returns.
			retained := b.AppendTo(nil)
			snapshot := bytes.Clone(retained)
			b.Reset()
			b.Add("mutated-after-reset")
			if !bytes.Equal(retained, snapshot) {
				t.Fatalf("Reset mutated AppendTo bytes:\n got %x\nwant %x", retained, snapshot)
			}
		})
	}
}

func uniqueKeys(keys []string) []string {
	seen := make(map[string]struct{}, len(keys))
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

func keysSorted(keys []string) bool {
	for i := 1; i < len(keys); i++ {
		if keys[i-1] > keys[i] {
			return false
		}
	}
	return true
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
