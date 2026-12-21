//go:build linux

package sandbox

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// fakeFirecrackerVsock is Firecracker's vsock Unix socket for one connection:
// it reads the CONNECT line and writes reply plus "\nHTTP". An empty reply
// closes the connection, as Firecracker does when nothing in the guest
// listens; stall holds it without answering.
func fakeFirecrackerVsock(t *testing.T, reply string, stall bool) (string, <-chan string) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "v.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	got := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		line, _ := bufio.NewReader(conn).ReadString('\n')
		got <- line
		switch {
		case stall:
			time.Sleep(3 * time.Second)
		case reply != "":
			_, _ = conn.Write([]byte(reply + "\nHTTP"))
			time.Sleep(time.Second)
		}
	}()

	return path, got
}

func TestDialVsock(t *testing.T) {
	t.Parallel()

	t.Run("ok leaves the response bytes", func(t *testing.T) {
		t.Parallel()

		path, got := fakeFirecrackerVsock(t, "OK 1073741824", false)
		conn, err := dialVsock(t.Context(), path)
		require.NoError(t, err)
		defer conn.Close()

		assert.Equal(t, "CONNECT 49983\n", <-got)
		next := make([]byte, 4)
		_, err = conn.Read(next)
		require.NoError(t, err)
		assert.Equal(t, "HTTP", string(next))
	})

	t.Run("closed is refused", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "", false)
		_, err := dialVsock(t.Context(), path)
		require.ErrorIs(t, err, errVsockRefused)
		assert.Equal(t, "refused", vsockFallbackReason(err))
	})

	t.Run("not OK is refused", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "NOPE", false)
		_, err := dialVsock(t.Context(), path)
		require.ErrorIs(t, err, errVsockRefused)
	})

	t.Run("no answer times out", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "", true)
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()

		_, err := dialVsock(ctx, path)
		require.Error(t, err)
		assert.Equal(t, "timeout", vsockFallbackReason(err))
	})
}

func TestVsockRetryDeadline(t *testing.T) {
	t.Parallel()

	now := time.Now()
	tests := map[string]struct {
		requestDeadline time.Time
		bounded         bool
		want            time.Time
	}{
		"a request that ends first ends the retry": {requestDeadline: now.Add(10 * time.Millisecond), bounded: true, want: now.Add(10 * time.Millisecond)},
		"capped while the request has time":        {requestDeadline: now.Add(time.Second), bounded: true, want: now.Add(envdVsockRetryMax)},
		"capped without a request deadline":        {want: now.Add(envdVsockRetryMax)},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, vsockRetryDeadline(now, tc.requestDeadline, tc.bounded))
		})
	}

	t.Run("a retry near the request's end dials for half the time left", func(t *testing.T) {
		t.Parallel()

		ctx := context.WithValue(t.Context(), envdDeadlineKey{}, now.Add(10*time.Millisecond))
		ctx, cancel := context.WithDeadline(ctx, vsockRetryDeadline(now, now.Add(10*time.Millisecond), true))
		defer cancel()

		assert.Equal(t, 5*time.Millisecond, vsockDialBudget(ctx, now))
	})
}

func TestVsockDialBudget(t *testing.T) {
	t.Parallel()

	now := time.Now()
	requestDeadline := func(d time.Duration) func(*testing.T) context.Context {
		return func(t *testing.T) context.Context {
			t.Helper()

			return context.WithValue(t.Context(), envdDeadlineKey{}, now.Add(d))
		}
	}
	tests := map[string]struct {
		ctx  func(*testing.T) context.Context
		want time.Duration
	}{
		"half of the dial context's time": {
			ctx: func(t *testing.T) context.Context {
				t.Helper()

				ctx, cancel := context.WithDeadline(t.Context(), now.Add(400*time.Millisecond))
				t.Cleanup(cancel)

				return ctx
			},
			want: 200 * time.Millisecond,
		},
		"half of the request's time": {ctx: requestDeadline(300 * time.Millisecond), want: 150 * time.Millisecond},
		"capped":                     {ctx: requestDeadline(time.Minute), want: envdVsockDialMax},
		"no deadline": {
			ctx: func(t *testing.T) context.Context {
				t.Helper()

				return t.Context()
			},
			want: envdVsockDialMax,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, vsockDialBudget(tc.ctx(t), now))
		})
	}
}

// tcpEnvd is a TCP listener standing in for envd's TCP address.
func tcpEnvd(t *testing.T) string {
	t.Helper()

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	return ln.Addr().String()
}

// closedTCPAddr is a local TCP address that refuses connections.
func closedTCPAddr(t *testing.T) string {
	t.Helper()

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	return addr
}

// fakeBootingVsock is Firecracker's vsock socket for a guest whose envd starts
// listening on vsock after refusals connections: it closes those, as Firecracker
// does while nothing in the guest listens, and then answers OK, or with stall
// holds every later connection unanswered. It returns the socket path and the
// number of connections seen.
func fakeBootingVsock(t *testing.T, refusals int64, stall bool) (string, *atomic.Int64) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "v.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	var seen atomic.Int64
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
					return
				}
				if seen.Add(1) <= refusals {
					return
				}
				if !stall {
					_, _ = conn.Write([]byte("OK 1\nHTTP"))
				}
				time.Sleep(time.Second)
			}()
		}
	}()

	return path, &seen
}

// pipeAfter is a TCP dial that ignores its context and connects after d.
func pipeAfter(d time.Duration, peer chan<- net.Conn) func(context.Context) (net.Conn, error) {
	return func(context.Context) (net.Conn, error) {
		time.Sleep(d)
		c, p := net.Pipe()
		if peer != nil {
			peer <- p
		}

		return c, nil
	}
}

func TestDialEnvdRetriesVsockAfterRefusal(t *testing.T) {
	t.Parallel()

	collect := func(reasons *[]string) func(context.Context, string, error) {
		return func(_ context.Context, reason string, _ error) { *reasons = append(*reasons, reason) }
	}
	bounded := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		t.Cleanup(cancel)

		return ctx
	}

	t.Run("vsock that answers while TCP still connects wins and is no fallback", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeBootingVsock(t, 2, false)
		cancelled := make(chan struct{})
		pendingTCP := func(ctx context.Context) (net.Conn, error) {
			<-ctx.Done()
			close(cancelled)

			return nil, ctx.Err()
		}
		var reasons []string

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path, onFallback: collect(&reasons)}, pendingTCP)
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "unix", conn.RemoteAddr().Network())
		assert.Empty(t, reasons)
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			require.Fail(t, "the TCP dial was not cancelled after vsock connected")
		}
	})

	t.Run("TCP that connects first wins and counts the refusal", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeBootingVsock(t, 1<<30, false)
		var reasons []string

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path, onFallback: collect(&reasons)}, pipeAfter(30*time.Millisecond, nil))
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "pipe", conn.RemoteAddr().Network())
		assert.Equal(t, []string{"refused"}, reasons)
	})

	t.Run("a TCP connection that loses to vsock is closed", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeBootingVsock(t, 1, false)
		peer := make(chan net.Conn, 1)

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path}, pipeAfter(200*time.Millisecond, peer))
		require.NoError(t, err)
		defer conn.Close()
		require.Equal(t, "unix", conn.RemoteAddr().Network())
		p := <-peer
		read := make(chan error, 1)
		go func() {
			_, err := p.Read(make([]byte, 1))
			read <- err
		}()
		select {
		case err := <-read:
			require.ErrorIs(t, err, io.EOF)
		case <-time.After(time.Second):
			p.Close()
			require.Fail(t, "the TCP connection that lost to vsock was not closed")
		}
	})

	t.Run("a TCP error after a refusal is returned and is no fallback", func(t *testing.T) {
		t.Parallel()

		// A booting guest refuses both transports; nothing went over TCP.
		path, _ := fakeBootingVsock(t, 1<<30, false)
		errTCP := errors.New("connection refused")
		var reasons []string

		_, err := dialEnvdWith(bounded(t), vsockTarget{path: path, onFallback: collect(&reasons)},
			func(context.Context) (net.Conn, error) { return nil, errTCP })
		require.ErrorIs(t, err, errTCP)
		assert.Empty(t, reasons)
	})

	t.Run("vsock retries stop at the request deadline", func(t *testing.T) {
		t.Parallel()

		// net/http dials without the request's deadline; dialEnvd sees it only as
		// envdDeadlineKey, and a TCP dial waiting on ARP outlives the request.
		path, seen := fakeBootingVsock(t, 1<<30, false)
		ctx := context.WithValue(t.Context(), envdDeadlineKey{}, time.Now().Add(30*time.Millisecond))

		conn, err := dialEnvdWith(ctx, vsockTarget{path: path}, pipeAfter(300*time.Millisecond, nil))
		require.NoError(t, err)
		defer conn.Close()
		assert.Less(t, seen.Load(), int64(20), "about one try per 5 ms for 30 ms, not for the whole 300 ms TCP dial")
	})

	t.Run("a vsock error other than a refusal stops the retries and is the reason", func(t *testing.T) {
		t.Parallel()

		path, seen := fakeBootingVsock(t, 1, true)
		var reasons []string

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path, onFallback: collect(&reasons)}, pipeAfter(200*time.Millisecond, nil))
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, []string{"timeout"}, reasons)
		assert.Equal(t, int64(2), seen.Load())
	})

	t.Run("a vsock failure other than a refusal goes to TCP without retrying vsock", func(t *testing.T) {
		t.Parallel()

		path, seen := fakeBootingVsock(t, 0, false)

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path, reaped: func() bool { return true }}, pipeAfter(30*time.Millisecond, nil))
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "pipe", conn.RemoteAddr().Network())
		assert.Equal(t, int64(1), seen.Load())
	})

	t.Run("a vsock failure other than a refusal is counted only when TCP connects", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeBootingVsock(t, 0, false)
		reaped := func() bool { return true }
		errTCP := errors.New("connection refused")
		var reasons []string

		_, err := dialEnvdWith(bounded(t), vsockTarget{path: path, reaped: reaped, onFallback: collect(&reasons)},
			func(context.Context) (net.Conn, error) { return nil, errTCP })
		require.ErrorIs(t, err, errTCP)
		assert.Empty(t, reasons)

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path, reaped: reaped, onFallback: collect(&reasons)}, pipeAfter(30*time.Millisecond, nil))
		require.NoError(t, err)
		defer conn.Close()
		assert.Len(t, reasons, 1)
	})
}

// fakeSlowVsock is Firecracker's vsock socket for a guest that answers CONNECT with OK
// after delay, as one busy faulting its memory in after a restore does.
func fakeSlowVsock(t *testing.T, delay time.Duration) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "v.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
					return
				}
				time.Sleep(delay)
				_, _ = conn.Write([]byte("OK 1\nHTTP"))
				time.Sleep(time.Second)
			}()
		}
	}()

	return path
}

func TestDialEnvdRacesTCPWhenVsockIsSlow(t *testing.T) {
	t.Parallel()

	bounded := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		t.Cleanup(cancel)

		return ctx
	}

	t.Run("vsock that connects within its head start leaves TCP undialed", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "OK 1", false)
		var tcpDials atomic.Int64
		dialTCP := func(context.Context) (net.Conn, error) {
			tcpDials.Add(1)
			c, _ := net.Pipe()

			return c, nil
		}

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path}, dialTCP)
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "unix", conn.RemoteAddr().Network())
		assert.Zero(t, tcpDials.Load())
	})

	t.Run("TCP wins at once over a vsock that never answers, which is still reported as a timeout", func(t *testing.T) {
		t.Parallel()

		// Every CONNECT is held: vsock alone would wait out its whole budget, 200 ms here.
		path, _ := fakeBootingVsock(t, 0, true)
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		reasons := make(chan string, 1)
		report := func(_ context.Context, reason string, _ error) { reasons <- reason }

		start := time.Now()
		conn, err := dialEnvdWith(ctx, vsockTarget{path: path, onFallback: report}, pipeAfter(0, nil))
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "pipe", conn.RemoteAddr().Network())
		assert.Less(t, time.Since(start), 150*time.Millisecond, "TCP joins after the head start, not after vsock's budget")
		select {
		case reason := <-reasons:
			assert.Equal(t, "timeout", reason)
		case <-time.After(time.Second):
			require.Fail(t, "a vsock dial that never answered was not reported")
		}
	})

	t.Run("vsock that connects after its head start but before TCP wins, and TCP is cancelled", func(t *testing.T) {
		t.Parallel()

		path := fakeSlowVsock(t, 40*time.Millisecond)
		cancelled := make(chan struct{})
		pendingTCP := func(ctx context.Context) (net.Conn, error) {
			<-ctx.Done()
			close(cancelled)

			return nil, ctx.Err()
		}

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path}, pendingTCP)
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "unix", conn.RemoteAddr().Network())
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			require.Fail(t, "the TCP dial was not cancelled after vsock connected")
		}
	})

	t.Run("a TCP connection that loses the race is closed", func(t *testing.T) {
		t.Parallel()

		path := fakeSlowVsock(t, 40*time.Millisecond)
		peer := make(chan net.Conn, 1)

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path}, pipeAfter(150*time.Millisecond, peer))
		require.NoError(t, err)
		defer conn.Close()
		require.Equal(t, "unix", conn.RemoteAddr().Network())
		var p net.Conn
		select {
		case p = <-peer:
		case <-time.After(time.Second):
			require.Fail(t, "TCP was not dialed after vsock's head start")
		}
		read := make(chan error, 1)
		go func() {
			_, err := p.Read(make([]byte, 1))
			read <- err
		}()
		select {
		case err := <-read:
			require.ErrorIs(t, err, io.EOF)
		case <-time.After(time.Second):
			p.Close()
			require.Fail(t, "the TCP connection that lost to vsock was not closed")
		}
	})

	t.Run("a TCP error during the race leaves the dial to vsock", func(t *testing.T) {
		t.Parallel()

		path := fakeSlowVsock(t, 40*time.Millisecond)
		errTCP := errors.New("connection refused")

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path},
			func(context.Context) (net.Conn, error) { return nil, errTCP })
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "unix", conn.RemoteAddr().Network())
	})

	t.Run("a vsock connection that loses the race is closed and not reported", func(t *testing.T) {
		t.Parallel()

		reasons := make(chan string, 1)
		report := func(_ context.Context, reason string, _ error) { reasons <- reason }
		closed := make(chan struct{})
		path := filepath.Join(t.TempDir(), "v.sock")
		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
		require.NoError(t, err)
		t.Cleanup(func() { ln.Close() })
		go func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			r := bufio.NewReader(conn)
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
			time.Sleep(60 * time.Millisecond)
			_, _ = conn.Write([]byte("OK 1\n"))
			if _, err := r.ReadByte(); errors.Is(err, io.EOF) {
				close(closed)
			}
		}()

		conn, err := dialEnvdWith(bounded(t), vsockTarget{path: path, onFallback: report}, pipeAfter(0, nil))
		require.NoError(t, err)
		defer conn.Close()
		require.Equal(t, "pipe", conn.RemoteAddr().Network())
		select {
		case <-closed:
		case <-time.After(time.Second):
			require.Fail(t, "the vsock connection that lost to TCP was not closed")
		}
		select {
		case reason := <-reasons:
			require.Fail(t, "a vsock that connected late was reported as a failure", reason)
		case <-time.After(100 * time.Millisecond):
		}
	})
}

func TestRaceWinnerNamesTheTransport(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		network string
		addr    func(t *testing.T) string
		want    string
	}{
		"a Unix connection came over vsock": {
			network: "unix",
			addr: func(t *testing.T) string {
				t.Helper()
				path, _ := fakeFirecrackerVsock(t, "OK 1", false)

				return path
			},
			want: "vsock",
		},
		"a TCP connection came over TCP": {network: "tcp", addr: tcpEnvd, want: "tcp"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			conn, err := (&net.Dialer{}).DialContext(t.Context(), tc.network, tc.addr(t))
			require.NoError(t, err)
			defer conn.Close()
			assert.Equal(t, tc.want, raceWinner(conn))
		})
	}
}

func TestDialEnvdVia(t *testing.T) {
	t.Parallel()

	t.Run("vsock", func(t *testing.T) {
		t.Parallel()

		// TCP is refused: a vsock answer later than the head start cannot lose the race.
		path, _ := fakeFirecrackerVsock(t, "OK 1", false)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{path: path}, "tcp", closedTCPAddr(t))
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, "unix", conn.RemoteAddr().Network())
	})

	t.Run("firecracker reaped during the dial falls back to TCP", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "OK 1", false)
		addr := tcpEnvd(t)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{path: path, reaped: func() bool { return true }}, "tcp", addr)
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, addr, conn.RemoteAddr().String())
	})

	t.Run("vsock refused falls back to TCP", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "", false)
		addr := tcpEnvd(t)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{path: path}, "tcp", addr)
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, addr, conn.RemoteAddr().String())
	})

	t.Run("a fallback reports its reason, a vsock dial nothing", func(t *testing.T) {
		t.Parallel()

		// A vsock dial that loses the race to TCP is reported after the dial returns.
		reasons := make(chan string, 2)
		report := func(_ context.Context, reason string, err error) {
			assert.Error(t, err)
			reasons <- reason
		}
		refused, _ := fakeFirecrackerVsock(t, "", false)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{path: refused, onFallback: report}, "tcp", tcpEnvd(t))
		require.NoError(t, err)
		conn.Close()
		select {
		case reason := <-reasons:
			assert.Equal(t, "refused", reason)
		case <-time.After(time.Second):
			require.Fail(t, "the refused vsock dial was not reported")
		}

		served, _ := fakeFirecrackerVsock(t, "OK 1", false)
		conn, err = dialEnvdVia(t.Context(), vsockTarget{path: served, onFallback: report}, "tcp", closedTCPAddr(t))
		require.NoError(t, err)
		conn.Close()
		select {
		case reason := <-reasons:
			require.Fail(t, "a vsock dial was reported as a fallback", reason)
		case <-time.After(100 * time.Millisecond):
		}
	})

	t.Run("no vsock path dials TCP", func(t *testing.T) {
		t.Parallel()

		addr := tcpEnvd(t)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{}, "tcp", addr)
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, addr, conn.RemoteAddr().String())
	})
}

func newVsockFF(t *testing.T, device, transport bool) *featureflags.Client {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.EnvdVsockDeviceFlag.Key()).VariationForAll(device))
	td.Update(td.Flag(featureflags.EnvdVsockTransportFlag.Key()).VariationForAll(transport))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	return ff
}

func TestEnvdVsockDeviceFor(t *testing.T) {
	t.Parallel()

	current := func() (metadata.Template, error) { return metadata.Template{Version: metadata.CurrentVersion}, nil }
	v1Layout := func() (metadata.Template, error) { return metadata.Template{Version: metadata.DeprecatedVersion}, nil }
	build := func() (metadata.Template, error) { return metadata.Template{}, errors.New("not available") }
	cases := []struct {
		name      string
		fcVersion string
		flag      bool
		meta      func() (metadata.Template, error)
		want      bool
	}{
		{"flag on, release with vsock", "v1.17-0.4.1", true, current, true},
		{"flag off", "v1.17-0.4.1", false, current, false},
		{"release before vsock", "v1.17-0.3.0", true, current, false},
		{"legacy build", "v1.12.1_abcdef0", true, current, false},
		{"template on the v1 layout", "v1.17-0.4.1", true, v1Layout, false},
		{"build without metadata", "v1.17-0.4.1", true, build, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			config := &Config{FirecrackerConfig: fc.Config{FirecrackerVersion: c.fcVersion}}
			got := envdVsockDeviceFor(t.Context(), newVsockFF(t, c.flag, false), sandboxtypes.RuntimeMetadata{SandboxID: "sbx"}, config, c.meta)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestEnvdServesVsock(t *testing.T) {
	t.Parallel()

	for reported, want := range map[string]bool{
		"":                              true,  // no report yet
		"0.9.0":                         false, // a cached build layer's envd, before the build replaces it
		"0.13.1":                        false,
		"0.14.0":                        true,
		"0.15.2":                        true,
		"0.13.202612091332-16383649c72": false, // a build before the listener
		"0.13.202612091420-11a22937480": true,  // the first build with the listener
		"0.13.202612091653-8193874ec9f": true,
		"0.14.202612101200-0123456789a": true, // a build on a later line
		"garbage":                       true, // not admissible: unknown, so tried
	} {
		assert.Equal(t, want, envdServesVsock(reported, ""), "reported %q", reported)
	}

	for _, c := range []struct {
		name               string
		reported, expected string
		want               bool
	}{
		{"a template that kept an old envd, before any report", "", "0.10.2", false},
		{"a build before its cached layer's envd reports", "", "0.14.0", true},
		{"the report wins over an old template", "0.14.0", "0.10.2", true},
		{"the report wins over a new template", "0.12.0", "0.14.0", false},
		{"an inadmissible report falls back to the template", "garbage", "0.10.2", false},
	} {
		assert.Equal(t, c.want, envdServesVsock(c.reported, c.expected), c.name)
	}
}

func TestEnvdMayServeVsockReadsTheStagedEnvd(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name                         string
		offline, delivered, reported string
		want                         bool
	}{
		{name: "an old template with no upgrade, before any report", want: false},
		{name: "an offline upgrade to a vsock envd on an old template", offline: "0.14.0", want: true},
		{name: "a delivered vsock envd on an old template", delivered: "0.14.0", want: true},
		{name: "the report wins over the staged envd", offline: "0.14.0", reported: "0.12.0", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := &Sandbox{Metadata: &Metadata{Config: &Config{Envd: EnvdMetadata{Version: "0.10.2"}}}}
			if tc.offline != "" {
				s.offlineEnvdVersion.Store(&tc.offline)
			}
			if tc.delivered != "" {
				s.MarkEnvdDelivered(tc.delivered)
			}
			if tc.reported != "" {
				s.setLiveEnvdVersion(tc.reported)
			}
			assert.Equal(t, tc.want, s.envdMayServeVsock())
		})
	}
}

func TestLogVsockFallbackOncePerSandbox(t *testing.T) {
	t.Parallel()

	s := &Sandbox{Metadata: &Metadata{
		Config:  &Config{Envd: EnvdMetadata{Version: "0.14.0"}},
		Runtime: sandboxtypes.RuntimeMetadata{SandboxID: "sbx-vsock-fallback-log"},
	}}
	s.setLiveEnvdVersion("0.12.0")
	s.logVsockFallback(t.Context(), "refused", errVsockRefused)
	s.logVsockFallback(t.Context(), "timeout", context.DeadlineExceeded)

	logs := testLogObserver.FilterMessage("envd vsock dial failed, using TCP").
		FilterField(zap.String("sandbox.id", "sbx-vsock-fallback-log")).All()
	require.Len(t, logs, 1)
	fields := logs[0].ContextMap()
	assert.Equal(t, "refused", fields["reason"])
	assert.Equal(t, "0.14.0", fields["envd.version"])
	assert.Equal(t, "0.12.0", fields["envd_running_version"])
}

func TestEnvdVsockPathOffWithoutTransportFlag(t *testing.T) {
	t.Parallel()

	s := &Sandbox{
		Metadata:     &Metadata{Config: &Config{}, Runtime: sandboxtypes.RuntimeMetadata{SandboxID: "sbx"}},
		featureFlags: newVsockFF(t, true, false),
		// Never asked for its socket while the flag is off.
		process: &fc.Process{},
	}
	assert.Empty(t, s.envdVsockPath(t.Context()))
	assert.Equal(t, "tcp", s.envdTransport(t.Context()))
	assert.Equal(t, 100*time.Millisecond, s.EnvdTimeout(t.Context(), 100*time.Millisecond), "a TCP-only request keeps its timeout")
}

func TestEnvdTimeoutGivesEachTransportItsTime(t *testing.T) {
	t.Parallel()

	const perTransport = 100 * time.Millisecond
	tests := map[string]struct {
		vsockFirst bool
		wantVsock  time.Duration
	}{
		"TCP only keeps its timeout":                   {vsockFirst: false},
		"vsock first leaves TCP its time after a miss": {vsockFirst: true, wantVsock: perTransport},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			timeout := envdTimeout(tc.vsockFirst, perTransport)
			var vsock time.Duration
			if tc.vsockFirst {
				now := time.Now()
				vsock = vsockDialBudget(context.WithValue(t.Context(), envdDeadlineKey{}, now.Add(timeout)), now)
			}
			assert.Equal(t, tc.wantVsock, vsock, "vsock's time")
			assert.Equal(t, perTransport, timeout-vsock, "TCP's time")
		})
	}
}

// fakeFirecrackerEnvd is Firecracker's vsock socket with envd behind it: it
// answers CONNECT with OK and one HTTP request with body "vsock". stall holds
// the CONNECT unanswered.
func fakeFirecrackerEnvd(t *testing.T, stall bool) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "v.sock")
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		r := bufio.NewReader(conn)
		if _, err := r.ReadString('\n'); err != nil || stall {
			time.Sleep(3 * time.Second)

			return
		}
		_, _ = io.WriteString(conn, "OK 1\n")
		if _, err := http.ReadRequest(r); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nvsock")
	}()

	return path
}

// tcpEnvdServer answers every request with body "tcp".
func tcpEnvdServer(t *testing.T) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "tcp")
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func getVia(ctx context.Context, t *testing.T, client *http.Client, url string) (string, error) {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/health", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)

	return string(body), err
}

func TestSandboxTransportDialsVsockForEnvdRequests(t *testing.T) {
	t.Parallel()

	url := tcpEnvdServer(t)
	path := fakeFirecrackerEnvd(t, false)
	tagged := context.WithValue(t.Context(), envdDialKey{}, func(context.Context) vsockTarget { return vsockTarget{path: path} })

	body, err := getVia(tagged, t, &sandboxHttpClient, url)
	require.NoError(t, err)
	assert.Equal(t, "vsock", body, "a request made with EnvdContext goes over vsock")

	body, err = getVia(t.Context(), t, &sandboxHttpClient, url)
	require.NoError(t, err)
	assert.Equal(t, "tcp", body, "any other request dials TCP, as before")
}

func TestSandboxTransportFallsBackWithinTheRequestTimeout(t *testing.T) {
	t.Parallel()

	url := tcpEnvdServer(t)
	path := fakeFirecrackerEnvd(t, true)
	tagged := context.WithValue(t.Context(), envdDialKey{}, func(context.Context) vsockTarget { return vsockTarget{path: path} })

	// Shorter than envdVsockDialMax: only the request's own deadline leaves TCP its time.
	client := envdHTTPClient(sandboxHttpTransport, 800*time.Millisecond)
	body, err := getVia(tagged, t, &client, url)
	require.NoError(t, err)
	assert.Equal(t, "tcp", body)
}
