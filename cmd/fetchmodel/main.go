// Command fetchmodel downloads the embedding model, its vocabulary and the ONNX
// Runtime shared library into a local folder. Versions and checksums are
// pinned; nothing is written unless the download matches.
package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	modelURL   = "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41/"
	runtimeURL = "https://github.com/microsoft/onnxruntime/releases/download/v1.31.1/"
)

// item is one file to put in the output folder. If member is set, the
// download is an archive and only the regular file with that base name is
// kept.
type item struct {
	url    string
	sum    string // "sha256:<hex>", or "gitsha1:<hex>" for a git blob hash
	member string
	dest   string
}

var runtimes = map[string]item{
	"linux/amd64": {
		url:    runtimeURL + "onnxruntime-linux-x64-1.31.1.tgz",
		sum:    "sha256:c849e36a1ef3e22d4ff217b9d1ce4a3cf5b9467b975610913ae959ad5b16bdc9",
		member: "libonnxruntime.so.1.31.1",
		dest:   "libonnxruntime.so",
	},
	"linux/arm64": {
		url:    runtimeURL + "onnxruntime-linux-aarch64-1.31.1.tgz",
		sum:    "sha256:5317505e2da99be65f8e2775ba3c2afd6d2961fd78aba1bd8f56159f48820c78",
		member: "libonnxruntime.so.1.31.1",
		dest:   "libonnxruntime.so",
	},
	"darwin/arm64": {
		url:    runtimeURL + "onnxruntime-osx-arm64-1.31.1.tgz",
		sum:    "sha256:2e1344a1926ee50eb25b38153cb6992c3567515aef0e677a1a520a1798896d6f",
		member: "libonnxruntime.1.31.1.dylib",
		dest:   "libonnxruntime.dylib",
	},
	"windows/amd64": {
		url:    runtimeURL + "onnxruntime-win-x64-1.31.1.zip",
		sum:    "sha256:5869e26bb25314375f2d5ef1877e3ea06b1543d6c710e6e4a1ec2f7177ab4b2c",
		member: "onnxruntime.dll",
		dest:   "onnxruntime.dll",
	},
}

// items lists what to download for a platform such as "linux/amd64".
func items(platform string) ([]item, error) {
	rt, ok := runtimes[platform]
	if !ok {
		return nil, fmt.Errorf("no ONNX Runtime build pinned for %s", platform)
	}
	return []item{
		{
			url:  modelURL + "onnx/model.onnx",
			sum:  "sha256:6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
			dest: "model.onnx",
		},
		{
			url:  modelURL + "vocab.txt",
			sum:  "gitsha1:fb140275c155a9c7c5a3b3e0e77a9e839594a938",
			dest: "vocab.txt",
		},
		rt,
	}, nil
}

func verify(data []byte, sum string) error {
	kind, want, _ := strings.Cut(sum, ":")
	var got []byte
	switch kind {
	case "sha256":
		h := sha256.Sum256(data)
		got = h[:]
	case "gitsha1":
		h := sha1.New()
		fmt.Fprintf(h, "blob %d\x00", len(data))
		h.Write(data)
		got = h.Sum(nil)
	default:
		return fmt.Errorf("unknown checksum kind %q", kind)
	}
	if hex.EncodeToString(got) != want {
		return fmt.Errorf("checksum mismatch: got %s:%x, want %s", kind, got, sum)
	}
	return nil
}

// extract returns the regular file named member (by base name) from a .zip or
// .tgz archive.
func extract(name string, data []byte, member string) ([]byte, error) {
	switch {
	case strings.HasSuffix(name, ".zip"):
		zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return nil, err
		}
		for _, f := range zr.File {
			if path.Base(f.Name) == member && f.Mode().IsRegular() {
				rc, err := f.Open()
				if err != nil {
					return nil, err
				}
				defer rc.Close()
				return io.ReadAll(rc)
			}
		}
	case strings.HasSuffix(name, ".tgz"):
		gz, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		tr := tar.NewReader(gz)
		for {
			h, err := tr.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			if path.Base(h.Name) == member && h.Typeflag == tar.TypeReg {
				return io.ReadAll(tr)
			}
		}
	default:
		return nil, fmt.Errorf("unknown archive type: %s", name)
	}
	return nil, fmt.Errorf("%s not found in %s", member, name)
}

func download(url string) ([]byte, error) {
	resp, err := http.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return io.ReadAll(resp.Body)
}

// fetch downloads one item into dir. A plain file that is already there with
// the right checksum is left alone, and so is an existing library.
func fetch(it item, dir string) error {
	dest := filepath.Join(dir, it.dest)
	if old, err := os.ReadFile(dest); err == nil && (it.member != "" || verify(old, it.sum) == nil) {
		log.Printf("%s already present", dest)
		return nil
	}
	log.Printf("downloading %s", it.url)
	data, err := download(it.url)
	if err != nil {
		return err
	}
	if err := verify(data, it.sum); err != nil {
		return fmt.Errorf("%s: %w", it.url, err)
	}
	if it.member != "" {
		if data, err = extract(path.Base(it.url), data, it.member); err != nil {
			return err
		}
	}
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, dest)
}

func main() {
	dir := flag.String("dir", "models", "folder to download into")
	platform := flag.String("platform", runtime.GOOS+"/"+runtime.GOARCH, "platform of the ONNX Runtime library, as os/arch")
	flag.Parse()

	list, err := items(*platform)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}
	for _, it := range list {
		if err := fetch(it, *dir); err != nil {
			log.Fatal(err)
		}
	}
	log.Printf("done: %s", *dir)
}
