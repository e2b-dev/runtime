package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/mtlstest"
)

const sharedRemote = "192.0.2.10:40000"

func registryConn(t *testing.T) net.Conn {
	t.Helper()

	conn, peer := net.Pipe()
	t.Cleanup(func() {
		_ = conn.Close()
		_ = peer.Close()
	})

	return conn
}

func verifiedState(t *testing.T, id string) ConnState {
	t.Helper()

	leaf := mtlstest.NewRootCA(t, "root").Leaf(t, mtlstest.LeafSpec{SPIFFEID: id})

	return ConnState{TLS: true, ChainVerified: true, State: tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf.Cert}}}
}

// A peer can reuse its port before the server has closed the connection that
// had it. Both are the same verified caller, and the late close of the first
// must not take the second one's record with it.
func TestRegistryKeepsAReusedRemoteAddressOfOnePeerVerified(t *testing.T) {
	t.Parallel()

	first, second := registryConn(t), registryConn(t)
	older, newer := verifiedState(t, clientID), verifiedState(t, clientID)
	r := newConnRegistry()
	require.False(t, r.add(sharedRemote, first, older, false).conflicted)

	assert.False(t, r.add(sharedRemote, second, newer, false).conflicted)
	state, known := r.lookup(sharedRemote)
	require.True(t, known)
	assert.Equal(t, newer, state)

	r.remove(sharedRemote, first)
	state, known = r.lookup(sharedRemote)
	require.True(t, known, "the open connection stays on record")
	assert.Equal(t, newer, state)

	r.remove(sharedRemote, second)
	_, known = r.lookup(sharedRemote)
	assert.False(t, known)
}

// A lookup by address cannot tell connections apart, so none may be answered
// with another's verdict. That lasts after one of them closes, since a request
// of the closed connection can still ask, and ends with the last connection.
func TestRegistryTreatsDifferentCallersOnOneRemoteAddressAsUnverified(t *testing.T) {
	t.Parallel()

	unverified := verifiedState(t, clientID)
	unverified.ChainVerified = false
	for name, other := range map[string]ConnState{
		"another name":     verifiedState(t, strangerID),
		"plaintext":        {},
		"unverified chain": unverified,
		"no certificate":   {TLS: true, ChainVerified: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			verified := verifiedState(t, clientID)
			for _, states := range [][2]ConnState{{verified, other}, {other, verified}} {
				conns := [2]net.Conn{registryConn(t), registryConn(t)}
				r := newConnRegistry()
				require.False(t, r.add(sharedRemote, conns[0], states[0], false).conflicted)

				assert.True(t, r.add(sharedRemote, conns[1], states[1], false).conflicted)
				state, known := r.lookup(sharedRemote)
				require.True(t, known)
				assert.Equal(t, ConnState{Conflicted: true}, state)

				r.remove(sharedRemote, conns[0])
				state, known = r.lookup(sharedRemote)
				require.True(t, known)
				assert.Equal(t, ConnState{Conflicted: true}, state)

				third := registryConn(t)
				assert.True(t, r.add(sharedRemote, third, states[1], false).conflicted)
				r.remove(sharedRemote, conns[1])
				r.remove(sharedRemote, third)
				assert.False(t, r.add(sharedRemote, registryConn(t), verified, false).conflicted)
				state, known = r.lookup(sharedRemote)
				require.True(t, known)
				assert.Equal(t, verified, state)
			}
		})
	}
}

// Required refuses every request on a conflicted connection, so a flip closes
// them all and the callers reconnect.
func TestRegistryClosesEveryConnectionOfAConflictedRemoteAddress(t *testing.T) {
	t.Parallel()

	r := newConnRegistry()
	verified, plain := &hookedConn{Conn: registryConn(t)}, &hookedConn{Conn: registryConn(t)}
	for _, conn := range []*hookedConn{verified, plain} {
		conn.onClose = func() { r.remove(sharedRemote, conn) }
	}
	require.False(t, r.add(sharedRemote, verified, verifiedState(t, clientID), false).conflicted)
	require.True(t, r.add(sharedRemote, plain, ConnState{}, true).conflicted)

	closed, err := r.closeUnverified(func(string) bool { return true })
	require.NoError(t, err)
	assert.Equal(t, 2, closed)
	_, known := r.lookup(sharedRemote)
	assert.False(t, known)
}

func TestRegistryTreatsAConnectionWithoutAnAddressAsUnverified(t *testing.T) {
	t.Parallel()

	r := newConnRegistry()
	assert.True(t, r.add("", registryConn(t), verifiedState(t, clientID), false).conflicted)
	state, known := r.lookup("")
	require.True(t, known)
	assert.Equal(t, ConnState{Conflicted: true}, state)
}
