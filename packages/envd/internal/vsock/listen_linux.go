//go:build linux

package vsock

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// listener accepts vsock connections. Its fd is non-blocking and registered
// with the Go poller, so Accept parks a goroutine, not a thread, and Close
// wakes it.
type listener struct {
	file *os.File
	raw  syscall.RawConn
	addr Addr
	// peer is the only CID whose connections are kept.
	peer uint32
}

// Listen binds port on every local CID and keeps only connections from the
// host (CID 2); any other peer is closed at once. It fails only when the
// kernel has no vsock support; in a VM without the vsock device it succeeds
// and the listener never gets a connection.
func Listen(port uint32) (net.Listener, error) {
	return listen(port, unix.VMADDR_CID_HOST)
}

func listen(port, peer uint32) (net.Listener, error) {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("vsock socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_ANY, Port: port}); err != nil {
		unix.Close(fd)

		return nil, fmt.Errorf("vsock bind port %d: %w", port, err)
	}
	if err := unix.Listen(fd, unix.SOMAXCONN); err != nil {
		unix.Close(fd)

		return nil, fmt.Errorf("vsock listen port %d: %w", port, err)
	}

	file := os.NewFile(uintptr(fd), "vsock-listener")
	raw, err := file.SyscallConn()
	if err != nil {
		file.Close()

		return nil, fmt.Errorf("vsock listener raw conn: %w", err)
	}

	return &listener{file: file, raw: raw, addr: Addr{CID: unix.VMADDR_CID_ANY, Port: port}, peer: peer}, nil
}

func (l *listener) Accept() (net.Conn, error) {
	for {
		conn, err := l.accept()
		if err != nil {
			return nil, err
		}
		if conn.remote.CID == l.peer {
			return conn, nil
		}
		conn.Close()
	}
}

func (l *listener) accept() (*conn, error) {
	var (
		nfd       int
		peer      unix.Sockaddr
		acceptErr error
	)
	err := l.raw.Read(func(fd uintptr) bool {
		nfd, peer, acceptErr = unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)

		return !errors.Is(acceptErr, unix.EAGAIN)
	})
	if err != nil {
		return nil, err
	}
	if acceptErr != nil {
		// A net.OpError, as net's own listeners return, so http.Server retries
		// a temporary failure (EMFILE, ECONNABORTED) instead of stopping.
		return nil, &net.OpError{Op: "accept", Net: l.addr.Network(), Addr: l.addr, Err: os.NewSyscallError("accept4", acceptErr)}
	}

	remote := Addr{}
	if vm, ok := peer.(*unix.SockaddrVM); ok {
		remote = Addr{CID: vm.CID, Port: vm.Port}
	}

	return &conn{File: os.NewFile(uintptr(nfd), "vsock-conn"), local: l.addr, remote: remote}, nil
}

func (l *listener) Close() error { return l.file.Close() }

func (l *listener) Addr() net.Addr { return l.addr }

// conn is one accepted vsock stream. *os.File supplies Close and the
// deadlines, through the poller.
type conn struct {
	*os.File

	local  Addr
	remote Addr
}

// Read and Write return net.OpError, as net's own conns do: http.Server
// recognises its own deadline abort only on a net.Error, and otherwise
// cancels the connection, failing the next keep-alive request.
func (c *conn) Read(b []byte) (int, error) {
	n, err := c.File.Read(b)

	return n, c.opError("read", err)
}

func (c *conn) Write(b []byte) (int, error) {
	n, err := c.File.Write(b)

	return n, c.opError("write", err)
}

func (c *conn) opError(op string, err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		err = pathErr.Err
	}

	return &net.OpError{Op: op, Net: c.local.Network(), Source: c.local, Addr: c.remote, Err: err}
}

func (c *conn) LocalAddr() net.Addr  { return c.local }
func (c *conn) RemoteAddr() net.Addr { return c.remote }
