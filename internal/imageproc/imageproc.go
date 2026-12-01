// Package imageproc converts unified Incus image tarballs into the split
// layout that the simplestreams protocol expects.
//
// A unified image is a single (compressed) tarball containing metadata.yaml,
// an optional templates/ directory and either rootfs.img (virtual machine,
// qcow2) or a rootfs/ directory (container).
//
// Incus' simplestreams client only recognises virtual machine images in split
// form ("incus.tar.xz" metadata + "disk-kvm.img" root disk), so VM images are
// split into those two files. Unified container images are supported by the
// protocol as-is ("incus_combined.tar.gz") and are kept unchanged.
package imageproc

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"

	"github.com/ulikunitz/xz"
	"gopkg.in/yaml.v3"
)

// Image types.
const (
	TypeVM        = "virtual-machine"
	TypeContainer = "container"
)

// Output file names inside the destination directory.
const (
	MetaFileName     = "incus.tar.xz"
	RootFileName     = "disk-kvm.img"
	CombinedFileName = "incus_combined.tar" // plus the source's compression suffix
)

// Limits protecting against hostile or broken tarballs.
const (
	maxMetadataYAML = 1 << 20  // 1 MiB
	maxMetaTotal    = 64 << 20 // 64 MiB of metadata + templates
)

// Metadata is the subset of metadata.yaml that teastream cares about.
type Metadata struct {
	Architecture string            `yaml:"architecture" json:"architecture"`
	CreationDate int64             `yaml:"creation_date" json:"creation_date"`
	ExpiryDate   int64             `yaml:"expiry_date" json:"expiry_date,omitempty"`
	Properties   map[string]string `yaml:"properties" json:"properties,omitempty"`
}

// File describes one output file.
type File struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// Result describes a processed image.
type Result struct {
	Type     string   `json:"type"`
	Metadata Metadata `json:"metadata"`

	// Meta is the metadata tarball (VM) or the unified tarball (container).
	Meta File `json:"meta"`

	// Root is the root disk; only set for virtual machines.
	Root *File `json:"root,omitempty"`

	// Fingerprint is the Incus image fingerprint: sha256(meta || root) for
	// split images, sha256(meta) for unified ones.
	Fingerprint string `json:"fingerprint"`
}

type metaEntry struct {
	hdr  *tar.Header
	data []byte
}

// Process reads the unified image at srcPath and writes the simplestreams
// files into dstDir (which must exist).
//
// For containers the source file is moved into dstDir; for virtual machines
// it is left untouched and the caller may delete it.
func Process(ctx context.Context, srcPath, dstDir string) (*Result, error) {
	rc, err := openDecompressed(ctx, srcPath)
	if err != nil {
		return nil, err
	}

	defer func() { _ = rc.Close() }()

	var (
		metadata    *Metadata
		metaEntries []metaEntry
		metaTotal   int64
		isContainer bool
		root        *File
		rootFile    *os.File
		rootHash    hash.Hash
		combined    hash.Hash
		metaOut     *File
		metaLate    bool
	)

	defer func() {
		if rootFile != nil {
			_ = rootFile.Close()
		}
	}()

	tr := tar.NewReader(rc)
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return nil, fmt.Errorf("reading tarball: %w", err)
		}

		name := normalizeName(hdr.Name)
		switch {
		case name == "metadata.yaml" || name == "templates" || strings.HasPrefix(name, "templates/"):
			limit := int64(maxMetaTotal)
			if name == "metadata.yaml" {
				limit = maxMetadataYAML
			}

			data, err := io.ReadAll(io.LimitReader(tr, limit+1))
			if err != nil {
				return nil, fmt.Errorf("reading %s: %w", name, err)
			}

			if int64(len(data)) > limit {
				return nil, fmt.Errorf("%s is too large", name)
			}

			metaTotal += int64(len(data))
			if metaTotal > maxMetaTotal {
				return nil, errors.New("metadata and templates are too large")
			}

			if name == "metadata.yaml" {
				m := Metadata{}
				err = yaml.Unmarshal(data, &m)
				if err != nil {
					return nil, fmt.Errorf("parsing metadata.yaml: %w", err)
				}

				metadata = &m
			}

			h := *hdr
			metaEntries = append(metaEntries, metaEntry{hdr: &h, data: data})

			if metaOut != nil {
				// Metadata showed up after the root disk; the metadata
				// tarball (and the fingerprint) must be rebuilt at the end.
				metaLate = true
			}

		case name == "rootfs.img":
			if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
				return nil, errors.New("rootfs.img is not a regular file")
			}

			if root != nil {
				return nil, errors.New("duplicate rootfs.img in tarball")
			}

			// Write the metadata tarball now so that the fingerprint can be
			// computed in the same pass as the root disk.
			metaOut, err = writeMetaTarball(metaEntries, filepath.Join(dstDir, MetaFileName))
			if err != nil {
				return nil, err
			}

			combined = sha256.New()
			err = hashFileInto(filepath.Join(dstDir, MetaFileName), combined)
			if err != nil {
				return nil, err
			}

			rootFile, err = os.Create(filepath.Join(dstDir, RootFileName))
			if err != nil {
				return nil, err
			}

			rootHash = sha256.New()
			bw := bufio.NewWriterSize(rootFile, 1<<20)
			n, err := io.Copy(io.MultiWriter(bw, rootHash, combined), tr)
			if err != nil {
				return nil, fmt.Errorf("extracting rootfs.img: %w", err)
			}

			err = bw.Flush()
			if err != nil {
				return nil, err
			}

			err = rootFile.Close()
			rootFile = nil
			if err != nil {
				return nil, err
			}

			root = &File{Name: RootFileName, SHA256: hex.EncodeToString(rootHash.Sum(nil)), Size: n}

		case name == "rootfs" || strings.HasPrefix(name, "rootfs/"):
			isContainer = true
		}

		// A container tarball doesn't need to be fully read once the
		// metadata is known.
		if isContainer && metadata != nil && root == nil {
			break
		}
	}

	if metadata == nil {
		return nil, errors.New("tarball doesn't contain metadata.yaml")
	}

	if root != nil {
		if metaLate {
			metaOut, err = writeMetaTarball(metaEntries, filepath.Join(dstDir, MetaFileName))
			if err != nil {
				return nil, err
			}

			combined = sha256.New()
			for _, p := range []string{MetaFileName, RootFileName} {
				err = hashFileInto(filepath.Join(dstDir, p), combined)
				if err != nil {
					return nil, err
				}
			}
		}

		return &Result{
			Type:        TypeVM,
			Metadata:    *metadata,
			Meta:        *metaOut,
			Root:        root,
			Fingerprint: hex.EncodeToString(combined.Sum(nil)),
		}, nil
	}

	if !isContainer {
		return nil, errors.New("tarball contains neither rootfs.img nor rootfs/")
	}

	_ = rc.Close()

	// Unified container image: serve the source file unchanged.
	dst := filepath.Join(dstDir, CombinedFileName+compressionSuffix(srcPath))
	err = os.Rename(srcPath, dst)
	if err != nil {
		return nil, err
	}

	h := sha256.New()
	err = hashFileInto(dst, h)
	if err != nil {
		return nil, err
	}

	fi, err := os.Stat(dst)
	if err != nil {
		return nil, err
	}

	sum := hex.EncodeToString(h.Sum(nil))

	return &Result{
		Type:        TypeContainer,
		Metadata:    *metadata,
		Meta:        File{Name: filepath.Base(dst), SHA256: sum, Size: fi.Size()},
		Fingerprint: sum,
	}, nil
}

func compressionSuffix(p string) string {
	f, err := os.Open(p)
	if err != nil {
		return ""
	}

	defer func() { _ = f.Close() }()

	magic := make([]byte, 6)
	n, _ := io.ReadFull(f, magic)
	magic = magic[:n]

	switch {
	case bytes.HasPrefix(magic, xzMagic):
		return ".xz"
	case bytes.HasPrefix(magic, gzipMagic):
		return ".gz"
	default:
		return ""
	}
}

var (
	xzMagic   = []byte{0xfd, '7', 'z', 'X', 'Z', 0x00}
	gzipMagic = []byte{0x1f, 0x8b}
)

func normalizeName(name string) string {
	return strings.TrimPrefix(path.Clean("/"+name), "/")
}

// writeMetaTarball writes an xz compressed tarball containing the metadata
// entries and returns its description.
func writeMetaTarball(entries []metaEntry, dst string) (*File, error) {
	f, err := os.Create(dst)
	if err != nil {
		return nil, err
	}

	defer func() { _ = f.Close() }()

	h := sha256.New()
	counter := &countWriter{}
	out := io.MultiWriter(f, h, counter)

	xw, err := xz.NewWriter(out)
	if err != nil {
		return nil, err
	}

	tw := tar.NewWriter(xw)
	for _, e := range entries {
		hdr := *e.hdr
		hdr.Name = normalizeName(hdr.Name)
		if hdr.Typeflag == tar.TypeDir && !strings.HasSuffix(hdr.Name, "/") {
			hdr.Name += "/"
		}

		if hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA {
			hdr.Size = int64(len(e.data))
		}

		err = tw.WriteHeader(&hdr)
		if err != nil {
			return nil, fmt.Errorf("writing metadata tarball: %w", err)
		}

		if len(e.data) > 0 {
			_, err = tw.Write(e.data)
			if err != nil {
				return nil, fmt.Errorf("writing metadata tarball: %w", err)
			}
		}
	}

	err = tw.Close()
	if err != nil {
		return nil, err
	}

	err = xw.Close()
	if err != nil {
		return nil, err
	}

	err = f.Close()
	if err != nil {
		return nil, err
	}

	return &File{Name: filepath.Base(dst), SHA256: hex.EncodeToString(h.Sum(nil)), Size: counter.n}, nil
}

type countWriter struct{ n int64 }

func (c *countWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

func hashFileInto(p string, h hash.Hash) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}

	defer func() { _ = f.Close() }()

	_, err = io.Copy(h, f)
	return err
}

// openDecompressed opens srcPath and returns a reader over its decompressed
// content. xz, gzip and uncompressed tarballs are supported. When the xz
// binary is available it is used, as it is much faster than the pure Go
// decoder.
func openDecompressed(ctx context.Context, srcPath string) (io.ReadCloser, error) {
	f, err := os.Open(srcPath)
	if err != nil {
		return nil, err
	}

	magic := make([]byte, 6)
	n, _ := io.ReadFull(f, magic)
	magic = magic[:n]

	_, err = f.Seek(0, io.SeekStart)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	switch {
	case bytes.HasPrefix(magic, xzMagic):
		xzBin, err := exec.LookPath("xz")
		if err == nil {
			cmd := exec.CommandContext(ctx, xzBin, "--decompress", "--stdout", "--threads=0")
			cmd.Stdin = f
			stderr := &bytes.Buffer{}
			cmd.Stderr = stderr

			stdout, err := cmd.StdoutPipe()
			if err != nil {
				_ = f.Close()
				return nil, err
			}

			err = cmd.Start()
			if err != nil {
				_ = f.Close()
				return nil, err
			}

			return &cmdReader{ReadCloser: stdout, cmd: cmd, file: f, stderr: stderr}, nil
		}

		xr, err := xz.NewReader(bufio.NewReaderSize(f, 1<<20))
		if err != nil {
			_ = f.Close()
			return nil, err
		}

		return &wrappedReader{Reader: xr, closer: f}, nil

	case bytes.HasPrefix(magic, gzipMagic):
		gr, err := gzip.NewReader(bufio.NewReaderSize(f, 1<<20))
		if err != nil {
			_ = f.Close()
			return nil, err
		}

		return &wrappedReader{Reader: gr, closer: f}, nil

	default:
		return f, nil
	}
}

type wrappedReader struct {
	io.Reader
	closer io.Closer
}

func (w *wrappedReader) Close() error { return w.closer.Close() }

type cmdReader struct {
	io.ReadCloser
	cmd    *exec.Cmd
	file   *os.File
	stderr *bytes.Buffer
	done   bool
	eof    bool
}

func (c *cmdReader) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	if errors.Is(err, io.EOF) && !c.eof {
		c.eof = true
		c.done = true
		waitErr := c.cmd.Wait()
		if waitErr != nil {
			return n, fmt.Errorf("xz: %w: %s", waitErr, strings.TrimSpace(c.stderr.String()))
		}
	}

	return n, err
}

func (c *cmdReader) Close() error {
	_ = c.ReadCloser.Close()
	if !c.done {
		c.done = true
		if c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
		}

		_ = c.cmd.Wait()
	}

	return c.file.Close()
}
