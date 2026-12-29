package handlers

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/spiffe/go-spiffe/v2/bundle/jwtbundle"
	"github.com/spiffe/go-spiffe/v2/bundle/spiffebundle"
	"github.com/spiffe/go-spiffe/v2/federation"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/svid/jwtsvid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

type projectTokenVerifier struct {
	keys                          *jwtbundle.Bundle
	audience                      string
	projectControlPlaneHostDomain string
}

func newProjectTokenVerifier(ctx context.Context, bundleURL, audience, projectControlPlaneHostDomain string) (*projectTokenVerifier, error) {
	if bundleURL == "" {
		return nil, nil
	}
	if audience == "" {
		return nil, errors.New("PROJECT_TOKEN_AUDIENCE is required when PROJECT_TOKEN_BUNDLE_URL is set")
	}
	if err := id.ValidateProjectHostDomain(projectControlPlaneHostDomain); err != nil {
		return nil, err
	}
	if err := auth.ValidateKeySetURL(bundleURL, "PROJECT_TOKEN_BUNDLE_URL"); err != nil {
		return nil, err
	}

	p := &projectTokenVerifier{
		keys:                          jwtbundle.New(spiffeid.TrustDomain{}),
		audience:                      audience,
		projectControlPlaneHostDomain: projectControlPlaneHostDomain,
	}
	go federation.WatchBundle(ctx, p.keys.TrustDomain(), bundleURL, p)

	return p, nil
}

func (p *projectTokenVerifier) NextRefresh(hint time.Duration) time.Duration {
	if hint > 0 {
		return hint
	}

	return 5 * time.Second
}

func (p *projectTokenVerifier) OnUpdate(bundle *spiffebundle.Bundle) {
	keys := bundle.JWTAuthorities()
	for _, key := range keys {
		if _, ok := key.(*ecdsa.PublicKey); !ok {
			p.OnError(errors.New("expected an ECDSA public key from STS"))

			return
		}
	}
	p.keys.SetJWTAuthorities(keys)
}

func (p *projectTokenVerifier) OnError(err error) {
	logger.L().Warn(context.Background(), "Refreshing project token bundle", zap.Error(err))
}

func (a *APIStore) GetTeamFromProjectToken(ctx context.Context, ginCtx *gin.Context, raw string) (*types.Team, *auth.APIError) {
	project, err := a.projectTokens.verify(raw)
	if err != nil {
		return nil, &auth.APIError{Code: http.StatusUnauthorized, Err: err}
	}

	team, apiErr := authservice.LookupTeamByID(ctx, a.authService, uuid.UUID(project))
	if apiErr != nil {
		return nil, apiErr
	}
	if hostErr := a.checkProjectHost(ctx, ginCtx, team.ID); hostErr != nil {
		return nil, hostErr
	}

	return team, nil
}

// Projects have separate trust domains but share this plane's STS keys.
func (p *projectTokenVerifier) GetJWTBundleForTrustDomain(domain spiffeid.TrustDomain) (*jwtbundle.Bundle, error) {
	return jwtbundle.FromJWTAuthorities(domain, p.keys.JWTAuthorities()), nil
}

func (p *projectTokenVerifier) verify(raw string) (id.ProjectID, error) {
	if p == nil {
		return id.ProjectID{}, errors.New("project token authentication is disabled")
	}
	svid, err := jwtsvid.ParseAndValidate(raw, p, []string{p.audience})
	if err != nil {
		return id.ProjectID{}, errors.New("invalid project token")
	}
	host := svid.ID.TrustDomain().String()
	project, err := id.ParseProjectHost(host, p.projectControlPlaneHostDomain)
	if err != nil || host != project.Host(p.projectControlPlaneHostDomain) {
		return id.ProjectID{}, errors.New("invalid project trust domain")
	}
	binding, ok := strings.CutPrefix(svid.ID.Path(), "/wif/")
	if !ok || binding == "" || strings.Contains(binding, "/") {
		return id.ProjectID{}, errors.New("invalid workload identity")
	}

	return project, nil
}
