package pool

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/proxy/tracking"
)

func TestGuestPortRefusals(t *testing.T) {
	t.Parallel()

	refused := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	for _, tc := range []struct {
		name  string
		guest bool
		port  uint64
		err   error
		want  int
	}{
		{"user port", true, 9000, refused, 1},
		{"envd", true, uint64(consts.DefaultEnvdServerPort), refused, 0},
		{"proxy hop", false, 9000, refused, 0},
		{"timeout", true, 9000, context.DeadlineExceeded, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			d := testDestination("sandbox", false)
			d.DefaultToPortError = tc.guest
			d.SandboxPort = tc.port
			var count int
			d.OnPortRefused = func(context.Context) { count++ }
			p := New(1, 1, time.Second, false)
			req := httptest.NewRequestWithContext(WithDestination(t.Context(), d), http.MethodGet, "http://sandbox/", nil)
			rr := httptest.NewRecorder()
			p.Get(t.Context(), d).ErrorHandler(rr, req, tc.err)
			require.Equal(t, http.StatusBadGateway, rr.Code)
			assert.Equal(t, tc.want, count)
		})
	}
}

func testDestination(connectionKey string, insecureSkipTLSVerify bool) *Destination {
	return &Destination{
		Url:                   &url.URL{Scheme: "https", Host: "127.0.0.1:8443"},
		SandboxId:             "test-sandbox",
		ConnectionKey:         connectionKey,
		RequestLogger:         logger.NewNopLogger(),
		InsecureSkipTLSVerify: insecureSkipTLSVerify,
	}
}

// Reuse is the expected outcome, not a bug: a key already in the pool keeps the
// TLS policy of the destination that built it.
func TestPoolReusesClientAcrossInsecureSkipTLSVerify(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		first bool
	}{
		{name: "first destination skips verification", first: true},
		{name: "first destination verifies", first: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := New(4, 1, time.Second, false)

			client := p.Get(t.Context(), testDestination("lifecycle", tt.first))
			require.NotNil(t, client)

			assert.Same(t, client, p.Get(t.Context(), testDestination("lifecycle", !tt.first)))
			assert.Equal(t, tt.first, client.transport.TLSClientConfig.InsecureSkipVerify)
		})
	}
}

func TestPoolBuildsOneClientPerConnectionKey(t *testing.T) {
	t.Parallel()

	p := New(4, 1, time.Second, false)

	first := p.Get(t.Context(), testDestination("lifecycle-a", true))
	second := p.Get(t.Context(), testDestination("lifecycle-b", false))

	assert.NotSame(t, first, second)
	assert.Equal(t, 2, p.Size())
	assert.True(t, first.transport.TLSClientConfig.InsecureSkipVerify)
	assert.False(t, second.transport.TLSClientConfig.InsecureSkipVerify)
}

// Without keep-alive every request dials again, so only a kept session spares
// the second connection a full handshake. The test server's certificate is
// self-signed, so the destination skips verification; a verified session is
// kept the same way and checked against the server's name again on resume.
func TestPoolResumesTLSSessionOnNewConnection(t *testing.T) {
	t.Parallel()

	resumed := make(chan bool, 2)
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		resumed <- r.TLS.DidResume
	}))
	upstream.StartTLS()
	t.Cleanup(upstream.Close)

	p := New(4, 1, time.Second, true)
	d := testDestination("tls", true)
	var err error
	d.Url, err = url.Parse(upstream.URL)
	require.NoError(t, err)
	client := p.Get(t.Context(), d)

	for range 2 {
		ctx, release, err := client.Acquire(t.Context())
		require.NoError(t, err)
		w := httptest.NewRecorder()
		client.ServeHTTP(w, httptest.NewRequestWithContext(WithDestination(ctx, d), http.MethodGet, "/", nil))
		release()
		require.Equal(t, http.StatusOK, w.Code)
	}

	assert.False(t, <-resumed, "the first connection has no session to resume")
	assert.True(t, <-resumed, "the second connection resumes the first one's session")
	assert.EqualValues(t, 2, p.TotalConnections())
}

// Copying a response must not cost a fresh buffer each time. The measurement
// covers the whole exchange, the upstream server's side included, so it stays
// under one copy buffer only while that buffer is reused.
//
//nolint:paralleltest // TotalAlloc is process-wide, so a concurrent test's allocations land in the measurement.
func TestProxyClientReusesCopyBuffers(t *testing.T) {
	body := strings.Repeat("x", 1<<10)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(upstream.Close)

	p := New(4, 1, time.Second, false)
	d := testDestination("plain", false)
	var err error
	d.Url, err = url.Parse(upstream.URL)
	require.NoError(t, err)
	client := p.Get(t.Context(), d)

	serve := func() {
		ctx, release, err := client.Acquire(t.Context())
		require.NoError(t, err)
		defer release()
		w := httptest.NewRecorder()
		client.ServeHTTP(w, httptest.NewRequestWithContext(WithDestination(ctx, d), http.MethodGet, "/", nil))
		require.Equal(t, body, w.Body.String())
	}
	serve() // dials, so the measured requests reuse the connection

	const responses = 200
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range responses {
		serve()
	}
	runtime.ReadMemStats(&after)

	assert.Less(t, (after.TotalAlloc-before.TotalAlloc)/responses, uint64(copyBufferSize))
}

// The wrap decorates the transport once per key, with that key, and the
// client keeps the transport the wrap returns.
func TestPoolWrapsTheTransportOncePerConnectionKey(t *testing.T) {
	t.Parallel()

	var keys []string
	p := New(4, 1, time.Second, false, WithTransportWrap(func(key string, base *http.Transport) *http.Transport {
		keys = append(keys, key)
		wrapped := base.Clone()
		wrapped.MaxResponseHeaderBytes = 1 << 10 // a mark the test can read back

		return wrapped
	}))
	client := p.Get(t.Context(), testDestination("lifecycle-a", false))
	assert.Same(t, client, p.Get(t.Context(), testDestination("lifecycle-a", false)))
	assert.Equal(t, []string{"lifecycle-a"}, keys)
	assert.Equal(t, int64(1<<10), client.transport.MaxResponseHeaderBytes)
	assert.Same(t, client.transport, client.ReverseProxy.Transport)
}

// A wrapped dial may return a connection with CloseWrite; the pool keeps a
// full close (tracking.Connection), so the proxy never waits on a half-close.
func TestPoolWrappedDialHasNoCloseWrite(t *testing.T) {
	t.Parallel()

	server, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	go func() {
		for {
			c, err := server.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	p := New(4, 1, time.Second, false, WithTransportWrap(func(_ string, base *http.Transport) *http.Transport {
		base.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, addr) // a *net.TCPConn, which has CloseWrite
		}

		return base
	}))
	conn, err := p.Get(t.Context(), testDestination("lifecycle-a", false)).transport.DialContext(t.Context(), "tcp", server.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, ok := conn.(interface{ CloseWrite() error })
	assert.False(t, ok)
}

// ConnectDone pauses a real successful TCP dial before the transport can
// register it. Cleanup must wait for that socket, not just its registry.
func TestOwnerJoinsLateDial(t *testing.T) {
	t.Parallel()
	p := New(4, 1, time.Second, false)
	d := testDestination("lifetime", false)
	d.Owner = p.NewOwner()
	client := p.Get(t.Context(), d)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	connected, resume := make(chan struct{}), make(chan struct{})
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{ConnectDone: func(_, _ string, err error) {
		if err == nil {
			close(connected)
			<-resume
		}
	}})
	type dialResult struct {
		conn net.Conn
		err  error
	}
	dialDone := make(chan dialResult, 1)
	go func() {
		conn, err := client.transport.DialContext(ctx, "tcp", listener.Addr().String())
		dialDone <- dialResult{conn, err}
	}()
	peer, err := listener.Accept()
	require.NoError(t, err)
	defer peer.Close()
	<-connected
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, d.Owner.Close(canceled), context.Canceled)
	close(resume)
	result := <-dialDone
	if result.conn != nil {
		defer result.conn.Close()
	}
	require.NoError(t, d.Owner.Close(t.Context()))
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF, "cleanup must close the late socket before returning")
	require.ErrorIs(t, result.err, errOwnerClosed)
	assert.Zero(t, p.CurrentConnections())
	// A resolved stale request cannot recreate a client, even after a successor
	// with the same textual key has been admitted.
	successor := *d
	successor.Owner = p.NewOwner()
	next := p.Get(t.Context(), &successor)
	require.NotSame(t, client, next)
	_, _, err = p.Get(t.Context(), d).Acquire(t.Context())
	require.ErrorIs(t, err, errOwnerClosed)
	require.NoError(t, d.Owner.Close(t.Context()))
	conn, err := next.transport.DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	require.NoError(t, successor.Owner.Close(t.Context()))
	assert.Zero(t, p.Size())
}

func TestOwnerCancelsReadinessRetry(t *testing.T) {
	t.Parallel()
	p := New(4, 5, time.Second, false)
	d := testDestination("retry", false)
	d.Owner = p.NewOwner()
	client := p.Get(t.Context(), d)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	failed, resume := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int32
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{ConnectDone: func(_, _ string, _ error) {
		if attempts.Add(1) == 1 {
			close(failed)
			<-resume
		}
	}})
	done := make(chan error, 1)
	go func() { _, err := client.transport.DialContext(ctx, "tcp", address); done <- err }()
	<-failed
	d.Owner.Stop()
	close(resume)
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, d.Owner.Close(t.Context()))
	assert.EqualValues(t, 1, attempts.Load())
}

func TestOwnerStopsTLSHandshake(t *testing.T) {
	t.Parallel()
	p := New(4, 1, time.Second, false)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	d := testDestination("tls", true)
	d.Url.Host = listener.Addr().String()
	d.Owner = p.NewOwner()
	client := p.Get(t.Context(), d)
	done := make(chan error, 1)
	go func() {
		ctx, release, err := client.Acquire(t.Context())
		if err != nil {
			done <- err

			return
		}
		defer release()
		r, _ := http.NewRequestWithContext(ctx, http.MethodGet, d.Url.String(), nil)
		response, err := client.transport.RoundTrip(r)
		if response != nil {
			_ = response.Body.Close()
		}
		done <- err
	}()
	peer, err := listener.Accept()
	require.NoError(t, err)
	defer peer.Close()
	require.NoError(t, peer.SetDeadline(time.Now().Add(5*time.Second)))
	hello := make([]byte, 5)
	_, err = io.ReadFull(peer, hello)
	require.NoError(t, err)
	require.Equal(t, byte(22), hello[0], "backend observed TLS handshake")
	require.NoError(t, d.Owner.Close(t.Context()))
	require.Error(t, <-done)
	_, err = io.Copy(io.Discard, peer)
	// TCP reset or EOF both prove the backend socket ended.
	if err != nil {
		var timeout net.Error
		require.False(t, errors.As(err, &timeout) && timeout.Timeout())
	}
	assert.Zero(t, p.CurrentConnections())
}

type resetErrorConn struct{ net.Conn }

func (c resetErrorConn) Close() error {
	_ = c.Conn.Close()

	return io.ErrUnexpectedEOF
}

func TestResetErrorDoesNotRetainSettledOwner(t *testing.T) {
	t.Parallel()
	p := New(4, 1, time.Second, false)
	d := testDestination("reset-error", false)
	d.Owner = p.NewOwner()
	client := p.Get(t.Context(), d)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	conn, err := client.transport.DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	peer, err := listener.Accept()
	require.NoError(t, err)
	defer peer.Close()
	tracked := conn.(*tracking.Connection)
	tracked.Conn = resetErrorConn{Conn: tracked.Conn}
	closeErr := d.Owner.Close(t.Context())
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	assert.Zero(t, p.CurrentConnections())
	require.NoError(t, closeErr)
}

// A request that resolved its owner just before the stop still gets a client
// to be refused through; that client is not counted as a pool member.
func TestClientBuiltAfterStopIsNotCounted(t *testing.T) {
	t.Parallel()
	p := New(4, 1, time.Second, false)
	d := testDestination("late", false)
	d.Owner = p.NewOwner()
	require.NoError(t, d.Owner.Close(t.Context()))
	_, _, err := p.Get(t.Context(), d).Acquire(t.Context())
	require.ErrorIs(t, err, errOwnerClosed)
	assert.Zero(t, p.Size())
}

// A release whose budget runs out is retried; each retry must cost nothing
// that the eventual settlement does not give back.
func TestRetriedCloseLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	p := New(4, 1, time.Second, false)
	d := testDestination("retried", false)
	d.Owner = p.NewOwner()
	client := p.Get(t.Context(), d)
	_, release, err := client.Acquire(t.Context())
	require.NoError(t, err)
	before := runtime.NumGoroutine()
	for range 50 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		require.ErrorIs(t, d.Owner.Close(ctx), context.DeadlineExceeded)
		cancel()
	}
	assert.LessOrEqual(t, runtime.NumGoroutine(), before+2, "retried closes must not park goroutines")
	release()
	require.NoError(t, d.Owner.Close(t.Context()))
}
