package handlers

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/google/uuid"
	middleware "github.com/oapi-codegen/gin-middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func TestProjectBundleRejectsUnsafeURLs(t *testing.T) {
	t.Parallel()

	for _, endpoint := range []string{
		"http://sts.internal/bundle",
		"http://10.0.0.1/bundle",
		"http://127.0.0.1@sts.internal/bundle",
		"https:///bundle",
		"https://sts.internal/bundle?",
		"https://user@sts.internal/bundle",
		"https://sts.internal/bundle?key=value",
		"https://sts.internal/bundle#fragment",
	} {
		_, err := newProjectTokenVerifier(t.Context(), endpoint, "https://api.e2b.dev", "prj.e2b.dev")
		assert.Error(t, err, endpoint)
	}
}

func TestProjectBundleRefresh(t *testing.T) {
	t.Parallel()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	var rotate atomic.Bool
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		kid := "initial"
		if rotate.Load() {
			kid = "next"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"spiffe_refresh_hint": 1,
			"keys": []jose.JSONWebKey{
				{Key: key.Public(), KeyID: kid, Use: "jwt-svid"},
				{Key: key.Public(), KeyID: "ordinary", Use: "sig"},
			},
		})
	}))
	t.Cleanup(sts.Close)

	v, err := newProjectTokenVerifier(t.Context(), sts.URL, "https://api.e2b.dev", "prj.e2b.dev")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return v.keys.HasJWTAuthority("initial") }, 5*time.Second, 10*time.Millisecond)
	require.False(t, v.keys.HasJWTAuthority("ordinary"))

	rotate.Store(true)
	require.Eventually(t, func() bool { return v.keys.HasJWTAuthority("next") }, 5*time.Second, 10*time.Millisecond)
	require.False(t, v.keys.HasJWTAuthority("initial"))
}

func TestProjectBearer(t *testing.T) {
	t.Parallel()

	const audience = "https://api.e2b-staging.dev"
	teamID := uuid.New()
	const domain = "control.example.org"
	host := id.ProjectID(teamID).Host(domain)
	productionHost := id.ProjectID(teamID).Host("prj.e2b.dev")
	lookups := &identityLookups{team: &types.Team{Team: &teamdata.Team{ID: teamID}}}
	store := &APIStore{authService: lookups}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	public := jose.JSONWebKey{Key: key.Public(), KeyID: "plane", Use: "jwt-svid"}
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{public}})
	}))
	t.Cleanup(sts.Close)
	_, err = newProjectTokenVerifier(t.Context(), sts.URL, "", domain)
	require.ErrorContains(t, err, "PROJECT_TOKEN_AUDIENCE")
	_, err = newProjectTokenVerifier(t.Context(), sts.URL, audience, "")
	require.ErrorContains(t, err, "PROJECT_HOST_DOMAIN")
	store.projectTokens, err = newProjectTokenVerifier(t.Context(), sts.URL, audience, domain)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return store.projectTokens.keys.HasJWTAuthority(public.KeyID) }, 5*time.Second, 10*time.Millisecond)
	project := auth.NewProjectTokenAuthenticator(store.GetTeamFromProjectToken)

	spec, err := api.GetSwagger()
	require.NoError(t, err)
	spec.Servers = nil
	r := gin.New()
	r.Use(middleware.OapiRequestValidatorWithOptions(spec, &middleware.Options{
		Options: openapi3filter.Options{AuthenticationFunc: auth.CreateAuthenticationFunc([]auth.Authenticator{project}, nil)},
	}))
	r.GET("/sandboxes", func(c *gin.Context) {
		c.String(http.StatusOK, auth.MustGetTeamID(c).String())
	})
	request := func(signingKey *ecdsa.PrivateKey, aud, subject, issuer string) *httptest.ResponseRecorder {
		t.Helper()
		lookups.gotTeamID = ""
		signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: signingKey}, (&jose.SignerOptions{}).WithHeader("kid", public.KeyID))
		require.NoError(t, err)
		token, err := jwt.Signed(signer).Claims(jwt.Claims{
			Issuer:   issuer,
			Subject:  subject,
			Audience: jwt.Audience{aud},
			Expiry:   jwt.NewNumericDate(time.Now().Add(time.Minute)),
		}).Serialize()
		require.NoError(t, err)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sandboxes", nil)
		req.Header.Set(auth.HeaderAuthorization, "Bearer "+token)
		req.Header.Set(auth.HeaderTeamID, uuid.NewString())
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		return rec
	}

	issuer := "https://" + host
	subject := "spiffe://" + host + "/wif/binding"
	rec := request(key, audience, subject, issuer)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, teamID.String(), lookups.gotTeamID)
	require.Equal(t, teamID.String(), rec.Body.String())
	otherPlane, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	for _, tc := range []struct {
		key               *ecdsa.PrivateKey
		aud, subject, iss string
	}{
		{otherPlane, audience, subject, issuer},
		{key, "https://api.e2b.dev", subject, issuer},
		{key, issuer, subject, issuer},
		{key, audience, "spiffe://" + host + "/sandbox/binding", issuer},
		{key, audience, subject + "/extra", issuer},
		{key, audience, subject, "https://other.control.example.org"},
		{key, audience, "spiffe://" + productionHost + "/wif/binding", "https://" + productionHost},
		{key, audience, "spiffe://" + host + "./wif/binding", issuer + "."},
	} {
		rec := request(tc.key, tc.aud, tc.subject, tc.iss)
		require.GreaterOrEqual(t, rec.Code, 400)
		require.Empty(t, lookups.gotTeamID)
	}
}
