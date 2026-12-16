package handlers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
)

func TestMapCreateParamsMatchesTheRESTBody(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		req  sandboxes.CreateSandboxRequest
		body api.NewSandboxV2
	}{
		"template only": {
			req:  sandboxes.CreateSandboxRequest{TemplateID: "base"},
			body: api.NewSandboxV2{TemplateID: "base"},
		},
		"public traffic alone sets the network object": {
			req:  sandboxes.CreateSandboxRequest{TemplateID: "base", AllowPublicTraffic: new(false)},
			body: api.NewSandboxV2{TemplateID: "base", Network: &api.SandboxNetworkConfig{AllowPublicTraffic: new(false)}},
		},
		"an empty network object stays set": {
			req:  sandboxes.CreateSandboxRequest{TemplateID: "base", Network: &sandboxes.Network{}},
			body: api.NewSandboxV2{TemplateID: "base", Network: &api.SandboxNetworkConfig{}},
		},
		"empty DNS servers stay set": {
			req:  sandboxes.CreateSandboxRequest{TemplateID: "base", Network: &sandboxes.Network{DNSServers: &[]string{}}},
			body: api.NewSandboxV2{TemplateID: "base", Network: &api.SandboxNetworkConfig{DnsServers: &[]string{}}},
		},
		"every option": {
			req: sandboxes.CreateSandboxRequest{
				TemplateID:          "base",
				Timeout:             90 * time.Second,
				Metadata:            map[string]string{"owner": "test"},
				EnvVars:             map[string]string{"FOO": "bar"},
				AllowInternetAccess: new(false),
				AllowPublicTraffic:  new(false),
				CPUCount:            new(int32(4)),
				MemoryMB:            new(int32(2048)),
				AutoPause:           new(true),
				AutoPauseMemory:     new(false),
				AutoResume:          new(true),
				PausedRetention:     new(2 * time.Hour),
				IAMTokens:           map[string]sandboxes.IAMToken{"gcp": {Audience: "aud", TokenType: "JWT-SVID"}},
				VolumeMounts:        []sandboxes.VolumeMount{{Name: "data", Path: "/data", Deny: []string{"private"}}},
				Network: &sandboxes.Network{
					AllowOut:   []string{"example.com"},
					DenyOut:    []string{"0.0.0.0/0"},
					Rules:      map[string][]sandboxes.NetworkRule{"api.example.com": {{TransformHeaders: map[string]string{"Authorization": "Bearer x"}}, {}}},
					HTTPSPorts: []uint32{8443},
					EgressProxy: &sandboxes.EgressProxy{
						Address:  "proxy.example.com:1080",
						Username: new("user"),
						Password: new("pass"),
						TLS:      &sandboxes.EgressProxyTLS{Enabled: true, ServerName: new("proxy.example.com"), CACert: new("PEM")},
					},
					MaskRequestHost:      new("app.example.com"),
					DNSServers:           &[]string{"1.1.1.1"},
					ExposeLocalhostPorts: new(false),
				},
			},
			body: api.NewSandboxV2{
				TemplateID:             "base",
				Timeout:                new(int32(90)),
				Metadata:               new(api.SandboxMetadata{"owner": "test"}),
				EnvVars:                new(api.EnvVars{"FOO": "bar"}),
				AllowInternetAccess:    new(false),
				CpuCount:               new(int32(4)),
				MemoryMB:               new(int32(2048)),
				AutoPause:              new(true),
				AutoPauseMemory:        new(false),
				AutoResume:             &api.SandboxAutoResumeConfig{Enabled: true},
				PausedRetentionSeconds: new(int64(7200)),
				Iam:                    &api.SandboxIam{Tokens: &api.SandboxIamTokens{"gcp": {Audience: "aud", TokenType: "JWT-SVID"}}},
				VolumeMounts:           &[]api.SandboxVolumeMount{{Name: "data", Path: "/data", Deny: &[]string{"private"}}},
				Network: &api.SandboxNetworkConfig{
					AllowPublicTraffic: new(false),
					AllowOut:           &[]string{"example.com"},
					DenyOut:            &[]string{"0.0.0.0/0"},
					Rules: &map[string][]api.SandboxNetworkRule{"api.example.com": {
						{Transform: &api.SandboxNetworkTransform{Headers: &map[string]string{"Authorization": "Bearer x"}}},
						{},
					}},
					HttpsPorts: &[]uint32{8443},
					EgressProxy: &api.SandboxEgressProxyConfig{
						Address:  "proxy.example.com:1080",
						Username: new("user"),
						Password: new("pass"),
						Tls:      &api.SandboxEgressProxyTLSConfig{Enabled: true, ServerName: new("proxy.example.com"), CaCert: new("PEM")},
					},
					MaskRequestHost:      new("app.example.com"),
					DnsServers:           &[]string{"1.1.1.1"},
					ExposeLocalhostPorts: new(false),
				},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			params := mapCreateParams(tc.req)
			assert.Equal(t, newSandboxFromV2(tc.body), params.NewSandbox)
			assert.Equal(t, pausedTTLDuration(tc.body.PausedRetentionSeconds), params.pausedTTL)
			assert.Equal(t, sandbox.SandboxTimeoutDefaultV2, params.defaultTimeout)
		})
	}
}
