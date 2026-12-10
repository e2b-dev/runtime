//go:build linux

package oci

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/v1/remote"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const (
	// maxResumeAttempts is how many resume requests in a row may fail to
	// deliver a byte before the download fails.
	maxResumeAttempts = 4
	resumeBackoff     = 500 * time.Millisecond
)

// resumingTransport continues a GET response body that breaks before its
// Content-Length is read. Splicing the parts is safe only because the registry
// client verifies the blob digest over the whole body.
//
// Resume requests repeat the request that produced the body, so a blob served
// through a redirect resumes against the redirect target.
type resumingTransport struct {
	base    http.RoundTripper
	backoff time.Duration
}

// NewResumingTransport wraps base, or remote.DefaultTransport when base is
// nil, to resume interrupted registry blob downloads.
func NewResumingTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = remote.DefaultTransport
	}
	if _, ok := base.(*resumingTransport); ok {
		return base
	}

	return &resumingTransport{base: base, backoff: resumeBackoff}
}

func (t *resumingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	if req.Method != http.MethodGet || req.Header.Get("Range") != "" ||
		resp.StatusCode != http.StatusOK || resp.ContentLength <= 0 {
		return resp, nil
	}
	original := req
	for original.Response != nil && original.Response.Request != nil {
		original = original.Response.Request
	}
	// Only splice blob responses, which the registry client verifies by digest.
	if !strings.HasPrefix(original.URL.Path, "/v2/") || path.Base(path.Dir(original.URL.Path)) != "blobs" {
		return resp, nil
	}

	resp.Body = &resumingBody{
		transport: t,
		req:       req,
		body:      resp.Body,
		total:     resp.ContentLength,
	}

	return resp, nil
}

type resumingBody struct {
	transport *resumingTransport
	req       *http.Request
	body      io.ReadCloser
	total     int64
	offset    int64
	// attempts counts resume requests since the last byte was delivered.
	attempts     int
	rangeRefused bool
	err          error
}

func (b *resumingBody) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	if b.body == nil {
		return 0, http.ErrBodyReadAfterClose
	}

	for {
		n, err := b.body.Read(p)
		b.offset += int64(n)
		if n > 0 {
			b.attempts = 0
		}
		if err == nil || b.offset >= b.total {
			return n, err
		}
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}

		if resumeErr := b.resume(err); resumeErr != nil {
			b.err = fmt.Errorf("%w (resuming at byte %d of %d failed: %w)", err, b.offset, b.total, resumeErr)

			return n, b.err
		}
		if n > 0 {
			return n, nil
		}
	}
}

func (b *resumingBody) Close() error {
	body := b.body
	b.body = nil
	if body == nil {
		return nil
	}

	return body.Close()
}

func (b *resumingBody) resume(cause error) error {
	ctx := b.req.Context()
	_ = b.Close()

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if b.attempts >= maxResumeAttempts {
			if lastErr == nil {
				lastErr = errors.New("no data received")
			}

			return fmt.Errorf("gave up after %d attempts: %w", b.attempts, lastErr)
		}
		b.attempts++

		logger.L().Warn(ctx, "resuming interrupted image pull download",
			zap.String("host", b.req.URL.Host),
			zap.Int64("offset", b.offset),
			zap.Int64("total", b.total),
			zap.Int("attempt", b.attempts),
			zap.Error(cause),
		)

		if b.attempts > 1 && b.transport.backoff > 0 {
			timer := time.NewTimer(b.transport.backoff << (b.attempts - 2))
			select {
			case <-ctx.Done():
				timer.Stop()

				return ctx.Err()
			case <-timer.C:
			}
		}

		body, err := b.open()
		if err == nil {
			b.body = body

			return nil
		}
		lastErr = err
		cause = err
	}
}

func (b *resumingBody) open() (io.ReadCloser, error) {
	req := b.req.Clone(b.req.Context())
	if !b.rangeRefused {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", b.offset, b.total-1))
	}

	resp, err := b.transport.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		b.rangeRefused = true
	}

	if err := b.skipToOffset(resp); err != nil {
		_ = resp.Body.Close()

		return nil, err
	}

	return resp.Body, nil
}

func (b *resumingBody) skipToOffset(resp *http.Response) error {
	switch resp.StatusCode {
	case http.StatusPartialContent:
		contentRange := resp.Header.Get("Content-Range")
		start, end, total, err := parseContentRange(contentRange)
		if err != nil {
			return err
		}
		if b.rangeRefused || start != b.offset || end != b.total-1 || (total >= 0 && total != b.total) {
			return fmt.Errorf("Content-Range %q does not continue at byte %d of %d", contentRange, b.offset, b.total)
		}
		if resp.ContentLength >= 0 && resp.ContentLength != end-start+1 {
			return fmt.Errorf("Content-Length %d does not match Content-Range %q", resp.ContentLength, contentRange)
		}

		return nil
	case http.StatusOK:
		if resp.ContentLength >= 0 && resp.ContentLength != b.total {
			return fmt.Errorf("full response has %d bytes, the interrupted one had %d", resp.ContentLength, b.total)
		}
		if _, err := io.CopyN(io.Discard, resp.Body, b.offset); err != nil {
			return fmt.Errorf("skipping the %d bytes already read: %w", b.offset, err)
		}

		return nil
	default:
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
}

// parseContentRange parses "bytes <first>-<last>/<total>" and returns first,
// last and total, with total -1 when the server sent "*".
func parseContentRange(value string) (first, last, total int64, err error) {
	spec, ok := strings.CutPrefix(value, "bytes ")
	if !ok {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", value)
	}
	byteRange, size, ok := strings.Cut(spec, "/")
	if !ok {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", value)
	}
	firstByte, lastByte, ok := strings.Cut(byteRange, "-")
	if !ok {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", value)
	}
	first, err = strconv.ParseInt(firstByte, 10, 64)
	if err != nil || first < 0 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", value)
	}
	last, err = strconv.ParseInt(lastByte, 10, 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q: %w", value, err)
	}
	if size == "*" {
		return first, last, -1, nil
	}
	total, err = strconv.ParseInt(size, 10, 64)
	if err != nil || total <= last {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", value)
	}

	return first, last, total, nil
}
