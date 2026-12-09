//go:build linux

package sandbox

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A guest envd that accepts a process stream and then never answers or ends
// it cannot hold the host: the stream ends envdProcessSlack after its timeout.
func TestStartEnvdShellEndsAStalledStream(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/connect+proto")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	// A watchdog only: the host must end the stream long before it fires.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	s := envVarsSandbox(srv.URL, nil)
	stream, err := s.StartEnvdShell(ctx, "/bin/sh", []string{"-c", "true"}, "root", 100*time.Millisecond)
	if err == nil {
		defer stream.Close()
		for stream.Receive() {
		}
		err = stream.Err()
	}
	require.Error(t, err)
	assert.NoError(t, ctx.Err(), "the host cut the stream at timeout + envdProcessSlack, not the watchdog")
}
