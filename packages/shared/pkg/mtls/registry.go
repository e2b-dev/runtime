package mtls

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"

	"go.uber.org/zap"
)

// connEntry is one open connection a listener or server credentials admitted.
type connEntry struct {
	// conn is what the server behind the registry holds (its hooked
	// underlying connection for TLS), so closing it ends the connection
	// for both sides and runs the close hook that removes the entry.
	conn  net.Conn
	state ConnState
	// peer is the SPIFFE ID of a TLS peer with one valid SPIFFE SAN; empty otherwise.
	peer string
	// underRequired marks a plaintext connection whose handshake read
	// required, which admits plaintext only for its health checks.
	underRequired bool
	// arrival is where the connection arrived; see arrival.
	arrival string
	// conflicted marks a connection whose verdict a lookup must not give,
	// because it has shared its address with one of another verdict or has
	// no address. It lasts until the connection closes: a request of the
	// other connection can still be in flight after that one has closed.
	conflicted bool
}

// samePeer reports whether e and other are both verified as the same name,
// so that either may answer for the other.
func (e *connEntry) samePeer(other *connEntry) bool {
	return e.state.TLS && other.state.TLS &&
		e.state.ChainVerified && other.state.ChainVerified &&
		e.peer != "" && e.peer == other.peer
}

// connRegistry tracks open connections by remote address: what the
// multiplexer lookup answers from, and what a service closes on a flip to
// required (closeUnverified) or when a name leaves the allow-list
// (closeByPeer), since http.Server has no connection age. An address can hold
// several connections: a peer may reuse its port before the server has closed
// the connection that had it.
type connRegistry struct {
	mu    sync.Mutex
	conns map[string][]*connEntry
}

func newConnRegistry() *connRegistry {
	return &connRegistry{conns: map[string][]*connEntry{}}
}

// label names e in a log line: its peer when verified, or why it has none.
func (e *connEntry) label() string {
	switch {
	case !e.state.TLS:
		return "plaintext"
	case !e.state.ChainVerified:
		return "unverified"
	case e.peer == "":
		return "unnamed"
	default:
		return e.peer
	}
}

// sharing is what add found under the key it recorded a connection under.
type sharing struct {
	// peers holds the distinct labels of the open connections there, and is
	// empty when the new connection is alone.
	peers []string
	// conflicted reports that lookup treats none of them as verified.
	conflicted bool
}

// add records conn under key with what the handshake established. A lookup
// has only the address, so the open connections under one key share an
// answer: all of them must be verified as the same peer. Otherwise, or with an
// empty key, every one is conflicted and none is treated as verified.
func (r *connRegistry) add(key string, conn net.Conn, state ConnState, underRequired bool) sharing {
	entry := &connEntry{conn: conn, state: state, arrival: arrival(conn), underRequired: underRequired}
	if state.TLS && len(state.State.PeerCertificates) > 0 {
		if id, err := PeerID(state.State.PeerCertificates[0]); err == nil {
			entry.peer = id
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry.conflicted = key == ""
	for _, other := range r.conns[key] {
		entry.conflicted = entry.conflicted || other.conflicted || !entry.samePeer(other)
	}
	r.conns[key] = append(r.conns[key], entry)
	if len(r.conns[key]) == 1 {
		return sharing{conflicted: entry.conflicted}
	}

	shared := sharing{conflicted: entry.conflicted}
	for _, e := range r.conns[key] {
		e.conflicted = entry.conflicted
		if label := e.label(); !slices.Contains(shared.peers, label) {
			shared.peers = append(shared.peers, label)
		}
	}

	return shared
}

// logSharedRemote logs a connection that add did not find alone under key. One
// that shares with its own caller is logged too, since it is served on the
// verdict of an address that is not its alone.
func logSharedRemote(ctx context.Context, cfg ServerConfig, key string, shared sharing) {
	fields := []zap.Field{zap.String("listener", cfg.Name), zap.String("remote", key), zap.Strings("peers", shared.peers)}
	switch {
	case shared.conflicted:
		cfg.log().Warn(ctx, "mtls: open connections share a remote address or have none; none is treated as verified", fields...)
	case len(shared.peers) > 0:
		cfg.log().Info(ctx, "mtls: open connections of one peer share a remote address", fields...)
	}
}

// remove forgets conn under key and leaves other connections there alone; the
// close hooks call it, also for a connection that was never added.
func (r *connRegistry) remove(key string, conn net.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()

	left := slices.DeleteFunc(r.conns[key], func(e *connEntry) bool { return e.conn == conn })
	if len(left) == 0 {
		delete(r.conns, key)

		return
	}
	r.conns[key] = left
}

// lookup is a ConnStateLookup over the registry.
func (r *connRegistry) lookup(key string) (ConnState, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entries, known := r.conns[key]
	if !known {
		return ConnState{}, false
	}
	newest := entries[len(entries)-1]
	if newest.conflicted {
		return ConnState{Conflicted: true}, true
	}

	return newest.state, true
}

// arrivals returns where the open connections under key arrived. It is
// never nil: no connection under key is an empty answer.
func (r *connRegistry) arrivals(key string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	arrivals := make([]string, 0, len(r.conns[key]))
	for _, e := range r.conns[key] {
		arrivals = append(arrivals, e.arrival)
	}

	return arrivals
}

// closeUnverified closes every connection required would not admit now:
// plaintext ones a weaker mode admitted, TLS ones whose chain did not
// verify, and TLS ones whose peer has no identity or one that allowed does
// not admit. A conflicted one counts as unverified. After a flip they are
// what must reconnect. A plaintext connection required itself admitted, for
// a health check, stays.
func (r *connRegistry) closeUnverified(allowed func(id string) bool) (int, error) {
	return r.closeWhere(func(e *connEntry) bool {
		if e.conflicted {
			return true
		}
		if !e.state.TLS {
			return !e.underRequired
		}

		return !e.state.ChainVerified || e.peer == "" || !allowed(e.peer)
	})
}

// closeByPeer closes every TLS connection whose peer is id and returns how many.
func (r *connRegistry) closeByPeer(id string) int {
	closed, _ := r.closeWhere(func(e *connEntry) bool { return e.state.TLS && e.peer == id })

	return closed
}

// closeWhere closes the matching connections outside the lock, because each
// Close runs the hook that removes its entry.
func (r *connRegistry) closeWhere(match func(*connEntry) bool) (int, error) {
	r.mu.Lock()
	var victims []net.Conn
	for _, entries := range r.conns {
		for _, entry := range entries {
			if match(entry) {
				victims = append(victims, entry.conn)
			}
		}
	}
	r.mu.Unlock()

	var errs []error
	for _, conn := range victims {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}

	return len(victims), errors.Join(errs...)
}

// remoteKey is the registry key for conn: its remote address.
func remoteKey(conn net.Conn) string {
	if addr := conn.RemoteAddr(); addr != nil {
		return addr.String()
	}

	return ""
}
