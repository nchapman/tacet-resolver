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
	"os/exec"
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

type cmdReadCloser struct {
	cmd    *exec.Cmd
	pipe   io.ReadCloser
	stderr bytes.Buffer
	waited bool
	waitEr error
}

func (c *cmdReadCloser) Read(p []byte) (int, error) {
	n, err := c.pipe.Read(p)
	if errors.Is(err, io.EOF) {
		if waitErr := c.waitOnce(); waitErr != nil {
			return n, waitErr
		}
	}
	return n, err
}

func (c *cmdReadCloser) waitOnce() error {
	if c.waited {
		return c.waitEr
	}
	c.waited = true
	if err := c.cmd.Wait(); err != nil {
		msg := strings.TrimSpace(c.stderr.String())
		if msg != "" {
			c.waitEr = fmt.Errorf("xz decompress failed: %w (%s)", err, msg)
		} else {
			c.waitEr = fmt.Errorf("xz decompress failed: %w", err)
		}
	}
	return c.waitEr
}

func (c *cmdReadCloser) Close() error {
	_ = c.pipe.Close()
	if !c.waited {
		if c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
		}
		_ = c.cmd.Wait()
		c.waited = true
	}
	return c.waitEr
}

// openXZReader prefers native multi-threaded `xz -T0 -dc` (5-10x faster than
// pure-Go xz on multi-GB MusicBrainz dumps), falling back to ulikunitz/xz.
func openXZReader(path string) (io.ReadCloser, error) {
	if xzBin, err := exec.LookPath("xz"); err == nil {
		cmd := exec.Command(xzBin, "-T0", "-dc", path)
		rc := &cmdReadCloser{cmd: cmd}
		cmd.Stderr = &rc.stderr
		stdout, err := cmd.StdoutPipe()
		if err == nil {
			rc.pipe = stdout
			if err := cmd.Start(); err == nil {
				return &multiCloser{
					Reader:  bufio.NewReaderSize(rc, 1<<20),
					closers: []io.Closer{rc},
				}, nil
			}
		}
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	xzr, err := xz.NewReader(f)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("open xz reader for %s: %w", path, err)
	}
	return &multiCloser{Reader: xzr, closers: []io.Closer{f}}, nil
}

// OpenJSONLStream opens a MusicBrainz or AcoustID dump file for streaming JSONL
// lines. Supports `.tar.xz` (locating the entry matching tarEntrySuffix, e.g.
// "mbdump/release"), `.xz`, `.gz`, and plain `.jsonl` files.
func OpenJSONLStream(path, tarEntrySuffix string) (io.ReadCloser, error) {
	lower := strings.ToLower(path)
	switch {
	case strings.HasSuffix(lower, ".tar.xz"):
		xzrc, err := openXZReader(path)
		if err != nil {
			return nil, err
		}
		tr := tar.NewReader(xzrc)
		for {
			hdr, err := tr.Next()
			if errors.Is(err, io.EOF) {
				_ = xzrc.Close()
				return nil, fmt.Errorf("entry %q not found in %s", tarEntrySuffix, path)
			}
			if err != nil {
				_ = xzrc.Close()
				return nil, fmt.Errorf("read tar header in %s: %w", path, err)
			}
			if hdr.Typeflag != tar.TypeReg {
				continue
			}
			if tarEntrySuffix == "" || hdr.Name == tarEntrySuffix || strings.HasSuffix(hdr.Name, "/"+tarEntrySuffix) || strings.HasSuffix(hdr.Name, tarEntrySuffix) {
				return &multiCloser{Reader: tr, closers: []io.Closer{xzrc}}, nil
			}
		}

	case strings.HasSuffix(lower, ".xz"):
		return openXZReader(path)

	case strings.HasSuffix(lower, ".gz"):
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
		gzr, err := gzip.NewReader(bufio.NewReaderSize(f, 256*1024))
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("open gzip reader for %s: %w", path, err)
		}
		return &multiCloser{Reader: gzr, closers: []io.Closer{gzr, f}}, nil

	default:
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
		return f, nil
	}
}

// ScanJSONL streams newline-delimited JSON objects of arbitrary size without
// hitting bufio.Scanner's token size limit (important for large box-set releases).
func ScanJSONL(r io.Reader, fn func(line []byte) error) error {
	br := bufio.NewReaderSize(r, 1<<20)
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
