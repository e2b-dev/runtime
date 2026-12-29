// Package altused is the X-E2B-Alt-Used response header: the hosts a client
// can reach the control plane that answered at directly.
package altused

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"

	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Header is the response header that carries Hosts as JSON.
const Header = "X-E2B-Alt-Used"

// Hosts are the hosts of a control plane, the preferred one first.
type Hosts struct {
	// ControlPlane holds its API hosts.
	ControlPlane []string `json:"control_plane"`
	// DataPlane holds its sandbox hosts, which read the sandbox from the
	// routing headers.
	DataPlane []string `json:"data_plane"`
}

// Set names hosts in header and replaces any value it has.
func Set(header http.Header, hosts Hosts) error {
	value, err := json.Marshal(hosts)
	if err != nil {
		return fmt.Errorf("marshal hosts: %w", err)
	}
	header.Set(Header, string(value))

	return nil
}

// Merge names hosts in header after the ones it already names. A value that is
// malformed or does not name both kinds of host is replaced.
func Merge(header http.Header, hosts Hosts) {
	var named Hosts
	if err := json.Unmarshal([]byte(header.Get(Header)), &named); err == nil && len(named.ControlPlane) > 0 && len(named.DataPlane) > 0 {
		hosts.ControlPlane = slices.Concat(named.ControlPlane, hosts.ControlPlane)
		hosts.DataPlane = slices.Concat(named.DataPlane, hosts.DataPlane)
	}

	utils.Must0(Set(header, hosts))
}
