//go:build linux

package vsock

import (
	"bufio"
	"io"
	"net/http"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// TestListenServesHTTP serves one request over vsock loopback (CID 1), which
// needs the host's vsock_loopback module; without it the test is skipped.
func TestListenServesHTTP(t *testing.T) {
	t.Parallel()

	const port = 50983
	// Accepts the test's own loopback peer (CID 1) in place of the host.
	ln, err := listen(port, unix.VMADDR_CID_LOCAL)
	if err != nil {
		t.Skipf("no vsock on this host: %v", err)
	}

	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})}
	go srv.Serve(ln) //nolint:errcheck // ends with ErrServerClosed at cleanup
	t.Cleanup(func() { srv.Close() })

	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	if err := unix.Connect(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_LOCAL, Port: port}); err != nil {
		unix.Close(fd)
		t.Skipf("no vsock loopback on this host: %v", err)
	}
	conn := os.NewFile(uintptr(fd), "vsock-client")
	defer conn.Close()

	_, err = io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: envd\r\nConnection: close\r\n\r\n")
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "ok", string(body))
}

// A keep-alive connection serves a second request with a live context, as
// TCP does: a deadline abort between requests must not cancel the connection.
func TestListenServesKeepAliveRequests(t *testing.T) {
	t.Parallel()

	const port = 50987
	ln, err := listen(port, unix.VMADDR_CID_LOCAL)
	if err != nil {
		t.Skipf("no vsock on this host: %v", err)
	}

	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}
		_, _ = io.WriteString(w, "ok")
	})}
	go srv.Serve(ln) //nolint:errcheck // ends with ErrServerClosed at cleanup
	t.Cleanup(func() { srv.Close() })

	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	if err := unix.Connect(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_LOCAL, Port: port}); err != nil {
		unix.Close(fd)
		t.Skipf("no vsock loopback on this host: %v", err)
	}
	conn := os.NewFile(uintptr(fd), "vsock-client")
	defer conn.Close()
	reader := bufio.NewReader(conn)

	for i := range 2 {
		_, err = io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: envd\r\n\r\n")
		require.NoError(t, err)
		resp, err := http.ReadResponse(reader, nil)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)

		assert.Equal(t, http.StatusOK, resp.StatusCode, "request %d", i+1)
		assert.Equal(t, "ok", string(body), "request %d", i+1)
	}
}

// envd treats a taken vsock port as fatal, like a taken TCP port: the error
// must say so.
func TestListenReportsATakenPort(t *testing.T) {
	t.Parallel()

	const port = 50986
	ln, err := Listen(port)
	if err != nil {
		t.Skipf("no vsock on this host: %v", err)
	}
	t.Cleanup(func() { ln.Close() })

	_, err = Listen(port)
	require.ErrorIs(t, err, syscall.EADDRINUSE)
}

func TestListenClosedAcceptReturns(t *testing.T) {
	t.Parallel()

	ln, err := Listen(50984)
	if err != nil {
		t.Skipf("no vsock on this host: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ln.Accept()
		done <- err
	}()
	require.NoError(t, ln.Close())
	assert.Error(t, <-done)
}

// TestListenKeepsOnlyTheHost: Listen closes a connection from any CID but the
// host's, here the test's own loopback peer, without serving it.
func TestListenKeepsOnlyTheHost(t *testing.T) {
	t.Parallel()

	const port = 50985
	ln, err := Listen(port)
	if err != nil {
		t.Skipf("no vsock on this host: %v", err)
	}
	served := make(chan struct{}, 1)
	srv := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served <- struct{}{} })}
	go srv.Serve(ln) //nolint:errcheck // ends with ErrServerClosed at cleanup
	t.Cleanup(func() { srv.Close() })

	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	if err := unix.Connect(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_LOCAL, Port: port}); err != nil {
		unix.Close(fd)
		t.Skipf("no vsock loopback on this host: %v", err)
	}
	conn := os.NewFile(uintptr(fd), "vsock-client")
	defer conn.Close()

	_, _ = io.WriteString(conn, "GET /health HTTP/1.1\r\nHost: envd\r\n\r\n")
	n, _ := conn.Read(make([]byte, 1))
	assert.Equal(t, 0, n, "a non-host peer gets no reply")
	assert.Empty(t, served, "a non-host peer reached the handler")
}
