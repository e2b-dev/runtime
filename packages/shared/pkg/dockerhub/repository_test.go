package dockerhub

import (
	"errors"
	"net/http"
	"testing"

	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRemoveRegistryFromTag(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		tag     string
		want    string
		wantErr bool
	}{
		{
			name:    "tag with registry prefix",
			tag:     "docker.io/library/ubuntu:latest",
			want:    "library/ubuntu:latest",
			wantErr: false,
		},
		{
			name:    "tag without registry",
			tag:     "ubuntu:latest",
			want:    "library/ubuntu:latest",
			wantErr: false,
		},
		{
			name:    "tag without registry",
			tag:     "index.docker.io/ubuntu:latest",
			want:    "library/ubuntu:latest",
			wantErr: false,
		},
		{
			name:    "tag with custom registry",
			tag:     "gcr.io/my-project/my-image:v1.0.0",
			want:    "my-project/my-image:v1.0.0",
			wantErr: false,
		},
		{
			name:    "tag with port in registry",
			tag:     "localhost:5000/my-image:latest",
			want:    "my-image:latest",
			wantErr: false,
		},
		{
			name:    "invalid tag format",
			tag:     ":::invalid",
			want:    "",
			wantErr: true,
		},
		{
			name:    "empty tag",
			tag:     "",
			want:    "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := removeRegistryFromTag(tt.tag)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNoopRemoteRepositoryUsesTransport(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("proxy transport hit")
	repo := NewNoopRemoteRepository(WithTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, sentinel
	})))

	_, err := repo.GetImage(t.Context(), "ubuntu:24.04", containerregistry.Platform{OS: "linux", Architecture: "amd64"})
	require.ErrorIs(t, err, sentinel)
}
