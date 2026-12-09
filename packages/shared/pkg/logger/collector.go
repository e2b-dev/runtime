package logger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"
)

const collectorConnsPerHost = 64

// Primary and shadow routes need separate pools even when only their URL paths differ.
func NewCollectorTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxConnsPerHost = collectorConnsPerHost
	transport.MaxIdleConnsPerHost = collectorConnsPerHost
	// Let each destination retain its idle pool without evicting another's connections.
	transport.MaxIdleConns = 0

	return transport
}

func NewShadowCollectorTransport() *http.Transport {
	transport := NewCollectorTransport()
	transport.MaxConnsPerHost = 0
	// Retain admitted connections until the idle timeout, even when the route limit changes.
	transport.MaxIdleConnsPerHost = math.MaxInt

	return transport
}

func PostLog(ctx context.Context, client *http.Client, url string, line []byte, timeout time.Duration) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(line))
	if err != nil {
		return fmt.Errorf("create log request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send log: %w", err)
	}
	defer resp.Body.Close()

	// Read through EOF for connection reuse; the body may echo customer logs.
	_, err = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return errors.Join(fmt.Errorf("unexpected log response status %d", resp.StatusCode), err)
	}

	return err
}
