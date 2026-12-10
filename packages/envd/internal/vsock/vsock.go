// Package vsock lets envd serve its API on the VM's virtio-vsock device, so the
// host reaches envd without going through the sandbox network.
package vsock

import "strconv"

// Addr is a vsock endpoint: a context ID (CID) and a port.
type Addr struct {
	CID  uint32
	Port uint32
}

func (a Addr) Network() string { return "vsock" }

func (a Addr) String() string {
	return strconv.FormatUint(uint64(a.CID), 10) + ":" + strconv.FormatUint(uint64(a.Port), 10)
}
