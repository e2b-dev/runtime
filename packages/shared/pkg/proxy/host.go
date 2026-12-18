package proxy

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

const (
	sandboxSharedHostSubdomain = "sandbox."
	// projectIDPrefix turns a project host's first label back into a public
	// project ID.
	projectIDPrefix = "prj_"
)

// HostOption changes which hosts GetTargetFromRequest reads the sandbox from
// the routing headers for.
type HostOption func(*hostOptions)

type hostOptions struct {
	projectHostDomains []string
}

// WithProjectHostDomains makes GetTargetFromRequest also read a project host,
// <project>.<domain> for one of domains, from the routing headers, as it
// reads the shared host sandbox.<domain> (see ProjectHostDomain). A listed
// domain serves project hosts only: GetTargetFromRequest refuses every other
// host under it, a sandbox host and the shared host included, as its DNS
// answers no other name. With no domains, the default, it reads none. A proxy
// that lists domains must not pass a project host on to one that does not.
func WithProjectHostDomains(domains ...string) HostOption {
	normalized := normalizeProjectHostDomains(domains)

	return func(o *hostOptions) {
		o.projectHostDomains = normalized
	}
}

func GetTargetFromRequest(opts ...HostOption) func(r *http.Request) (sandboxId string, port uint64, err error) {
	var o hostOptions
	for _, opt := range opts {
		opt(&o)
	}

	return func(r *http.Request) (sandboxId string, port uint64, err error) {
		if hostname := requestHostname(r.Host); underProjectHostDomain(hostname, o.projectHostDomains) {
			return projectHostTarget(r.Header, hostname, o.projectHostDomains)
		}

		if hasRoutingHeaders(r.Header) && shouldParseHeaders(r.Host) {
			var ok bool
			sandboxId, port, ok, err = parseHeaders(r.Header)
			if err != nil {
				return "", 0, err
			} else if ok {
				if err := id.ValidateSandboxID(sandboxId); err != nil {
					return "", 0, ErrInvalidSandboxID
				}

				return sandboxId, port, nil
			}
		}

		sandboxId, port, err = parseHost(r.Host)
		if err != nil {
			return "", 0, err
		}

		if err := id.ValidateSandboxID(sandboxId); err != nil {
			return "", 0, ErrInvalidSandboxID
		}

		return sandboxId, port, nil
	}
}

// projectHostTarget reads the sandbox of a host under a listed project host
// domain. Only a project host with both routing headers names one.
func projectHostTarget(h http.Header, hostname string, domains []string) (sandboxID string, port uint64, err error) {
	if _, ok := projectHostDomain(hostname, domains); !ok {
		return "", 0, ErrInvalidHost
	}

	sandboxID, port, ok, err := parseHeaders(h)
	if err != nil {
		return "", 0, err
	}
	if !ok {
		return "", 0, ErrInvalidHost
	}
	if err := id.ValidateSandboxID(sandboxID); err != nil {
		return "", 0, ErrInvalidSandboxID
	}

	return sandboxID, port, nil
}

func shouldParseHeaders(host string) bool {
	hostname := requestHostname(host)
	_, sharedHost := sharedHostDomain(hostname)

	return sharedHost || isLocalHostname(hostname)
}

func requestHostname(host string) string {
	return (&url.URL{Host: host}).Hostname()
}

func isLocalHostname(hostname string) bool {
	// An IP address cannot encode sandbox routing info (like {port}-{sandboxId}.{domain}),
	// so header-based routing is the only mechanism that can work for IP hosts.
	return hostname == "localhost" || net.ParseIP(hostname) != nil
}

func SandboxSharedHostDomain(host string) (string, bool) {
	return sharedHostDomain(requestHostname(host))
}

func sharedHostDomain(hostname string) (string, bool) {
	domain, ok := strings.CutPrefix(hostname, sandboxSharedHostSubdomain)

	return domain, ok && domain != ""
}

// ProjectHostDomain reports whether host is a project host under one of
// domains, and returns its domain as written: the hostname without its first
// label. A project host is <project>.<domain>, one label directly under a
// listed domain, and that label is a public project ID without its prj_
// prefix. With no domains, no host is one.
func ProjectHostDomain(host string, domains []string) (string, bool) {
	return projectHostDomain(requestHostname(host), normalizeProjectHostDomains(domains))
}

// projectHostDomain matches hostname against domains, which are normalized.
// Host names are case-insensitive, so it compares them in lowercase, without
// a trailing dot.
func projectHostDomain(hostname string, domains []string) (string, bool) {
	if len(domains) == 0 {
		return "", false
	}
	label, domain, found := strings.Cut(hostname, ".")
	if !found || domain == "" {
		return "", false
	}
	if !slices.Contains(domains, strings.TrimSuffix(strings.ToLower(domain), ".")) {
		return "", false
	}
	if _, err := id.ParseProjectID(projectIDPrefix + strings.ToLower(label)); err != nil {
		return "", false
	}

	return domain, true
}

// underProjectHostDomain reports whether hostname is below one of domains,
// which are normalized, at any depth.
func underProjectHostDomain(hostname string, domains []string) bool {
	hostname = strings.TrimSuffix(strings.ToLower(hostname), ".")

	return slices.ContainsFunc(domains, func(domain string) bool {
		return strings.HasSuffix(hostname, "."+domain)
	})
}

// normalizeProjectHostDomains lowercases domains and drops empty entries,
// surrounding spaces and trailing dots, so they compare with a hostname.
func normalizeProjectHostDomains(domains []string) []string {
	normalized := make([]string, 0, len(domains))
	for _, domain := range domains {
		domain = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(domain)), ".")
		if domain != "" {
			normalized = append(normalized, domain)
		}
	}

	return normalized
}

// MatchSandboxHost reports whether host addresses sandboxID and port, read as
// GetTargetFromRequest reads it with no options: <port>-<id>.<domain>, or
// sandbox.<domain> with the routing headers in h. On a match it returns the host's domain, the
// part after the sandbox label, as written; otherwise it returns "" and false.
func MatchSandboxHost(host string, h http.Header, sandboxID string, port uint64) (domain string, ok bool) {
	hostname := requestHostname(host)

	var hostID string
	var hostPort uint64
	var err error
	if domain, ok = sharedHostDomain(hostname); ok {
		hostID, hostPort, ok, err = parseHeaders(h)
	} else {
		_, domain, ok = strings.Cut(hostname, ".")
		hostID, hostPort, err = parseHost(host)
	}

	if !ok || err != nil || hostID != sandboxID || hostPort != port {
		return "", false
	}

	return domain, true
}

func hasRoutingHeaders(h http.Header) bool {
	return h.Get(headerSandboxID) != "" || h.Get(headerSandboxPort) != ""
}

func parseHost(host string) (sandboxID string, port uint64, err error) {
	dot := strings.Index(host, ".")

	// There must be always domain part used
	if dot == -1 {
		return "", 0, ErrInvalidHost
	}

	// Keep only the left-most subdomain part, i.e. everything before the
	host = host[:dot]

	sandboxPortString, rest, found := strings.Cut(host, "-")
	if !found {
		return "", 0, ErrInvalidHost
	}

	sandboxID, _, _ = strings.Cut(rest, "-")

	sandboxPort, err := parsePort(sandboxPortString)
	if err != nil {
		return "", 0, err
	}

	return sandboxID, sandboxPort, nil
}

type MissingHeaderError struct {
	Header string
}

func (e MissingHeaderError) Error() string {
	return fmt.Sprintf("Missing header: %s", e.Header)
}

const (
	headerSandboxID   = "E2b-Sandbox-Id"
	headerSandboxPort = "E2b-Sandbox-Port"
)

func parseHeaders(h http.Header) (sandboxID string, port uint64, ok bool, err error) {
	sandboxID = h.Get(headerSandboxID)
	portString := h.Get(headerSandboxPort)

	if sandboxID == "" && portString == "" {
		return "", 0, false, nil
	}

	if sandboxID == "" {
		return "", 0, false, MissingHeaderError{Header: headerSandboxID}
	}

	if portString == "" {
		return "", 0, false, MissingHeaderError{Header: headerSandboxPort}
	}

	port, err = parsePort(portString)
	if err != nil {
		return "", 0, false, err
	}

	return sandboxID, port, true, nil
}

func parsePort(s string) (uint64, error) {
	port, err := strconv.ParseUint(s, 10, 16)
	if err != nil {
		return 0, InvalidSandboxPortError{s, err}
	}

	if port == 0 {
		return 0, InvalidSandboxPortError{s, errors.New("port must not be zero")}
	}

	return port, nil
}
