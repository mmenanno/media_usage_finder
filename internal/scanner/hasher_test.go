package scanner

import (
	"os"
	"path/filepath"
	"testing"
)

// Hashes are persisted in SQLite and compared across releases to group
// duplicates, so a dependency or toolchain bump must never change them.
func TestHashesStayStable(t *testing.T) {
	// Larger than the 1MB quick-hash chunk, and large enough to reach the
	// multi-chunk (SIMD) code paths.
	data := make([]byte, 3*1024*1024+123)
	for i := range data {
		data[i] = byte(i % 251)
	}
	path := filepath.Join(t.TempDir(), "sample.bin")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	size := int64(len(data))

	tests := []struct {
		algorithm, full, quick, partial string
	}{
		{
			"blake3",
			"62b3f6b8d7de8f2ecd6f2daee17f2046fa224b8aa0b14097dd7a2abd2a3abaae",
			"cd48bc87095697cf5bc2f70b484debc3c972bcd3bb1eb4e6fb3b8facadf1a249",
			"6f678b27feb9a070e87c5320ee3fd71775ae144e794d5be8056e7768d922c445",
		},
		{
			"sha256",
			"a9cdd46fa6f30331f1872b73511bba6fc8221737478e9f522dcae7e4b3474e24",
			"bd35143d52afb59012b1a99ec4b45762d3ba0be4094000e767d4ed2d9aa787f4",
			"8bb70ec7cf13b083536edd0d53a7fc3a7bab14152160dd8cf9ec5bb4495c1109",
		},
	}

	for _, tc := range tests {
		h := NewFileHasher(tc.algorithm, 64*1024)
		check := func(name, want string, got string, err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s %s: %v", tc.algorithm, name, err)
			}
			if got != want {
				t.Errorf("%s %s = %s, want %s", tc.algorithm, name, got, want)
			}
		}
		got, err := h.FullHash(path)
		check("full", tc.full, got, err)
		got, err = h.HashWithProgress(path, nil)
		check("progress", tc.full, got, err)
		got, err = h.QuickHash(path, size)
		check("quick", tc.quick, got, err)
		got, err = h.PartialHash(path, size, 2*1024*1024)
		check("partial", tc.partial, got, err)
	}
}
