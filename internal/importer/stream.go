package importer

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/ulikunitz/xz"
)

type multiCloser struct {
	io.Reader
	closers []io.Closer
}

func (m *multiCloser) Close() error {
	var firstErr error
	for _, c := range m.closers {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// OpenJSONLStream opens a MusicBrainz or AcoustID dump file for streaming JSONL
// lines. Supports `.tar.xz` (locating the entry matching tarEntrySuffix, e.g.
// "mbdump/release"), `.xz`, `.gz`, and plain `.jsonl` files.
func OpenJSONLStream(path, tarEntrySuffix string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	lower := strings.ToLower(path)
	switch {
	case strings.HasSuffix(lower, ".tar.xz"):
		xzr, err := xz.NewReader(f)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("open xz reader for %s: %w", path, err)
		}
		tr := tar.NewReader(xzr)
		for {
			hdr, err := tr.Next()
			if errors.Is(err, io.EOF) {
				_ = f.Close()
				return nil, fmt.Errorf("entry %q not found in %s", tarEntrySuffix, path)
			}
			if err != nil {
				_ = f.Close()
				return nil, fmt.Errorf("read tar header in %s: %w", path, err)
			}
			if hdr.Typeflag != tar.TypeReg {
				continue
			}
			if tarEntrySuffix == "" || hdr.Name == tarEntrySuffix || strings.HasSuffix(hdr.Name, "/"+tarEntrySuffix) || strings.HasSuffix(hdr.Name, tarEntrySuffix) {
				return &multiCloser{Reader: tr, closers: []io.Closer{f}}, nil
			}
		}

	case strings.HasSuffix(lower, ".xz"):
		xzr, err := xz.NewReader(f)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("open xz reader for %s: %w", path, err)
		}
		return &multiCloser{Reader: xzr, closers: []io.Closer{f}}, nil

	case strings.HasSuffix(lower, ".gz"):
		gzr, err := gzip.NewReader(f)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("open gzip reader for %s: %w", path, err)
		}
		return &multiCloser{Reader: gzr, closers: []io.Closer{gzr, f}}, nil

	default:
		return f, nil
	}
}

// ScanJSONL streams newline-delimited JSON objects of arbitrary size without
// hitting bufio.Scanner's token size limit (important for large box-set releases).
func ScanJSONL(r io.Reader, fn func(line []byte) error) error {
	br := bufio.NewReaderSize(r, 256*1024)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if cbErr := fn(trimmed); cbErr != nil {
				return cbErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// isValidUUID checks strict 36-character RFC 4122 hyphenated UUID format
// (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx) so invalid IDs never abort a Postgres COPY batch.
func isValidUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
