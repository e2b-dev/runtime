package jwks

import (
	"errors"
	"net/http"
	"net/url"
	"path"
	"strings"
)

type issuerTransport struct {
	base     http.RoundTripper
	issuer   *url.URL
	internal *url.URL
}

func internalIssuerClient(client *http.Client, issuer Issuer) (*http.Client, error) {
	if issuer.InternalURL == "" {
		return client, nil
	}
	internal, err := url.Parse(issuer.InternalURL)
	if err != nil {
		return nil, errors.New("invalid issuer.internalURL")
	}
	if (internal.Scheme != "http" && internal.Scheme != "https") || internal.Host == "" || internal.User != nil || internal.RawQuery != "" || internal.Fragment != "" {
		return nil, errors.New("issuer.internalURL must be an HTTP(S) base URL")
	}
	public, err := url.Parse(issuer.URL)
	if err != nil {
		return nil, err
	}
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	copied := *client
	copied.Transport = &issuerTransport{base: transport, issuer: public, internal: internal}
	copied.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }

	return &copied, nil
}

func (t *issuerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	prefix := strings.TrimRight(t.issuer.Path, "/")
	if path.Clean(request.URL.Path) != request.URL.Path || request.URL.Scheme != t.issuer.Scheme || request.URL.Host != t.issuer.Host || (request.URL.Path != prefix && !strings.HasPrefix(request.URL.Path, prefix+"/")) {
		return nil, errors.New("identity endpoint is outside the configured issuer")
	}
	copied := request.Clone(request.Context())
	target := *t.internal
	target.Path = strings.TrimRight(target.Path, "/") + strings.TrimPrefix(request.URL.Path, prefix)
	target.RawPath = ""
	target.RawQuery = request.URL.RawQuery
	copied.URL = &target
	copied.Host = target.Host

	return t.base.RoundTrip(copied)
}
