//go:build linux

package server

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

func TestSandboxConfigEnvironment(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		snapshot bool
		template map[string]string
		caller   map[string]string
		want     map[string]string
	}{
		"no variables": {},
		"image defaults without caller variables": {
			template: map[string]string{"PATH": "/opt/biped-env/bin:/usr/bin", "VIRTUAL_ENV": "/opt/biped-env"},
			want:     map[string]string{"PATH": "/opt/biped-env/bin:/usr/bin", "VIRTUAL_ENV": "/opt/biped-env"},
		},
		"caller variables without image defaults": {
			caller: map[string]string{"APP_CONFIG": "/etc/app.json"},
			want:   map[string]string{"APP_CONFIG": "/etc/app.json"},
		},
		"caller overrides image defaults and adds variables": {
			template: map[string]string{"PATH": "/opt/biped-env/bin:/usr/bin", "VIRTUAL_ENV": "/opt/biped-env"},
			caller:   map[string]string{"PATH": "/custom/bin", "APP_CONFIG": "/etc/app.json"},
			want:     map[string]string{"PATH": "/custom/bin", "VIRTUAL_ENV": "/opt/biped-env", "APP_CONFIG": "/etc/app.json"},
		},
		"empty caller value overrides image default": {
			template: map[string]string{"VIRTUAL_ENV": "/opt/biped-env"},
			caller:   map[string]string{"VIRTUAL_ENV": ""},
			want:     map[string]string{"VIRTUAL_ENV": ""},
		},
		"memory resume keeps the environment held by envd": {
			snapshot: true,
			template: map[string]string{"PATH": "/image/bin"},
		},
		"snapshot caller variables do not acquire template defaults": {
			snapshot: true,
			template: map[string]string{"PATH": "/image/bin", "VIRTUAL_ENV": "/image/venv"},
			caller:   map[string]string{"PATH": "/saved/caller/bin"},
			want:     map[string]string{"PATH": "/saved/caller/bin"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			templateBefore := maps.Clone(tc.template)
			callerBefore := maps.Clone(tc.caller)
			api := &orchestrator.SandboxConfig{EnvVars: tc.caller, Snapshot: tc.snapshot}
			config, err := sandboxConfigOf(api, fc.Config{}, tc.template)
			require.NoError(t, err)
			require.Equal(t, tc.want, config.Envd.Vars)
			require.Equal(t, templateBefore, tc.template)
			require.Equal(t, callerBefore, api.GetEnvVars())

			if config.Envd.Vars != nil {
				config.Envd.Vars["PATH"] = "/changed-after-start"
				require.Equal(t, templateBefore, tc.template, "runtime config must not change cached metadata")
				require.Equal(t, callerBefore, api.GetEnvVars(), "runtime config must not change the caller request")
			}
		})
	}
}
