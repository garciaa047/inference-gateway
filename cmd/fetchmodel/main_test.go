package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestVerify(t *testing.T) {
	data := []byte("hello\n")
	for _, tc := range []struct {
		sum string
		ok  bool
	}{
		{"sha256:5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03", true},
		{"gitsha1:ce013625030ba8dba906f756967f9e9ca394464a", true},
		{"sha256:0000000000000000000000000000000000000000000000000000000000000000", false},
		{"gitsha1:0000000000000000000000000000000000000000", false},
		{"md5:b1946ac92492d2347c6235b4d2611184", false},
	} {
		if err := verify(data, tc.sum); (err == nil) != tc.ok {
			t.Errorf("verify(%q): err = %v, want ok = %v", tc.sum, err, tc.ok)
		}
	}
}

func tgz(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	tw.WriteHeader(&tar.Header{Name: "pkg/lib/", Typeflag: tar.TypeDir, Mode: 0o755})
	tw.WriteHeader(&tar.Header{Name: "pkg/lib/libx.so.1", Typeflag: tar.TypeSymlink, Linkname: "libx.so.1.2"})
	body := []byte("library bytes")
	tw.WriteHeader(&tar.Header{Name: "pkg/lib/libx.so.1.2", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))})
	tw.Write(body)
	tw.Close()
	gz.Close()
	return buf.Bytes()
}

func TestExtract(t *testing.T) {
	got, err := extract("pkg.tgz", tgz(t), "libx.so.1.2")
	if err != nil || string(got) != "library bytes" {
		t.Fatalf("tgz: got %q, %v", got, err)
	}
	if _, err := extract("pkg.tgz", tgz(t), "libx.so.1"); err == nil {
		t.Error("tgz: a symlink should not count as the member")
	}

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, _ := zw.Create("pkg/lib/x.dll")
	w.Write([]byte("dll bytes"))
	zw.Close()
	got, err = extract("pkg.zip", buf.Bytes(), "x.dll")
	if err != nil || string(got) != "dll bytes" {
		t.Fatalf("zip: got %q, %v", got, err)
	}
	if _, err := extract("pkg.zip", buf.Bytes(), "y.dll"); err == nil {
		t.Error("zip: expected an error for a missing member")
	}
}

func TestFetch(t *testing.T) {
	archive := tgz(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(archive)
	}))
	defer srv.Close()
	sum := sha256.Sum256(archive)
	dir := t.TempDir()

	it := item{url: srv.URL + "/pkg.tgz", sum: "sha256:" + hex.EncodeToString(sum[:]), member: "libx.so.1.2", dest: "libx.so"}
	if err := fetch(it, dir); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "libx.so"))
	if err != nil || string(got) != "library bytes" {
		t.Fatalf("got %q, %v", got, err)
	}

	bad := item{url: srv.URL + "/pkg.tgz", sum: "sha256:00", member: "libx.so.1.2", dest: "other.so"}
	if err := fetch(bad, dir); err == nil {
		t.Fatal("expected a checksum error")
	}
	if _, err := os.Stat(filepath.Join(dir, "other.so")); !os.IsNotExist(err) {
		t.Errorf("file written despite checksum mismatch: %v", err)
	}
}

func TestItems(t *testing.T) {
	for platform := range runtimes {
		list, err := items(platform)
		if err != nil || len(list) != 3 {
			t.Errorf("%s: %d items, %v", platform, len(list), err)
		}
	}
	if _, err := items("plan9/386"); err == nil {
		t.Error("expected an error for an unpinned platform")
	}
}
