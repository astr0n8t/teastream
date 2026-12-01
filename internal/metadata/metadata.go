// Package metadata extracts metadata.yaml from an Incus metadata tarball.
package metadata

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/ulikunitz/xz"
	"gopkg.in/yaml.v3"
)

const maxMetadataYAML = 1 << 20 // 1 MiB

// Metadata is the subset of metadata.yaml that teastream uses.
type Metadata struct {
	Architecture string            `yaml:"architecture"`
	CreationDate int64             `yaml:"creation_date"`
	ExpiryDate   int64             `yaml:"expiry_date"`
	Properties   map[string]string `yaml:"properties"`
}

var (
	xzMagic   = []byte{0xfd, '7', 'z', 'X', 'Z', 0x00}
	gzipMagic = []byte{0x1f, 0x8b}
)

// FromTarball reads an (optionally xz or gzip compressed) tarball and
// returns the parsed metadata.yaml it contains.
func FromTarball(r io.Reader) (*Metadata, error) {
	br := bufio.NewReader(r)
	magic, _ := br.Peek(6)

	var tr *tar.Reader
	switch {
	case bytes.HasPrefix(magic, xzMagic):
		xr, err := xz.NewReader(br)
		if err != nil {
			return nil, fmt.Errorf("opening xz stream: %w", err)
		}

		tr = tar.NewReader(xr)

	case bytes.HasPrefix(magic, gzipMagic):
		gr, err := gzip.NewReader(br)
		if err != nil {
			return nil, fmt.Errorf("opening gzip stream: %w", err)
		}

		defer func() { _ = gr.Close() }()

		tr = tar.NewReader(gr)

	default:
		tr = tar.NewReader(br)
	}

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil, errors.New("tarball doesn't contain metadata.yaml")
		}

		if err != nil {
			return nil, fmt.Errorf("reading tarball: %w", err)
		}

		if strings.TrimPrefix(path.Clean("/"+hdr.Name), "/") != "metadata.yaml" {
			continue
		}

		data, err := io.ReadAll(io.LimitReader(tr, maxMetadataYAML+1))
		if err != nil {
			return nil, fmt.Errorf("reading metadata.yaml: %w", err)
		}

		if len(data) > maxMetadataYAML {
			return nil, errors.New("metadata.yaml is too large")
		}

		return Parse(data)
	}
}

// Parse parses the content of a metadata.yaml file.
func Parse(data []byte) (*Metadata, error) {
	m := &Metadata{}
	err := yaml.Unmarshal(data, m)
	if err != nil {
		return nil, fmt.Errorf("parsing metadata.yaml: %w", err)
	}

	if m.Architecture == "" {
		return nil, errors.New("metadata.yaml has no architecture")
	}

	return m, nil
}
