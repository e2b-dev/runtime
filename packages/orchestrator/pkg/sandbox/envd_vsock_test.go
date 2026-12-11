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

func TestDialEnvdVia(t *testing.T) {
	t.Parallel()

	t.Run("vsock", func(t *testing.T) {
		t.Parallel()

		path, _ := fakeFirecrackerVsock(t, "OK 1", false)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{path: path}, "tcp", tcpEnvd(t))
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

		var reasons []string
		report := func(_ context.Context, reason string, err error) {
			require.Error(t, err)
			reasons = append(reasons, reason)
		}
		refused, _ := fakeFirecrackerVsock(t, "", false)
		conn, err := dialEnvdVia(t.Context(), vsockTarget{path: refused, onFallback: report}, "tcp", tcpEnvd(t))
		require.NoError(t, err)
		conn.Close()

		served, _ := fakeFirecrackerVsock(t, "OK 1", false)
		conn, err = dialEnvdVia(t.Context(), vsockTarget{path: served, onFallback: report}, "tcp", tcpEnvd(t))
		require.NoError(t, err)
		conn.Close()

		assert.Equal(t, []string{"refused"}, reasons)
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
