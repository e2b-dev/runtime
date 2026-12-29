package handlers

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func TestProjectHostEnforcement(t *testing.T) {
	t.Parallel()

	const domain = "prj.example.com"
	const audience = "https://api.example.com"

	teamID := uuid.New()
	otherTeamID := uuid.New()
	userID := uuid.New()
	ownHost := id.ProjectID(teamID).Host(domain)
	otherHost := id.ProjectID(otherTeamID).Host(domain)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	public := jose.JSONWebKey{Key: key.Public(), KeyID: "plane", Use: "jwt-svid"}
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{public}}))
	}))
	t.Cleanup(sts.Close)

	projectTokens, err := newProjectTokenVerifier(t.Context(), sts.URL, audience, domain)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return projectTokens.keys.HasJWTAuthority(public.KeyID) }, 5*time.Second, 10*time.Millisecond)

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", public.KeyID))
	require.NoError(t, err)
	projectToken, err := jwt.Signed(signer).Claims(jwt.Claims{
		Subject:  "spiffe://" + ownHost + "/wif/binding",
		Audience: jwt.Audience{audience},
		Expiry:   jwt.NewNumericDate(time.Now().Add(time.Minute)),
	}).Serialize()
	require.NoError(t, err)

	spec, err := api.GetSwagger()
	require.NoError(t, err)
	spec.Servers = nil

	credentials := map[string]map[string]string{
		"api key":       {auth.HeaderAPIKey: "e2b_test_key"},
		"project token": {auth.HeaderAuthorization: "Bearer " + projectToken},
		"user token":    {auth.HeaderAuthorization: "Bearer user-token", auth.HeaderTeamID: teamID.String()},
	}

	cases := []struct {
		name       string
		host       string
		wantStatus int
	}{
		{"matching project host", ownHost, http.StatusOK},
		{"matching project host with port", ownHost + ":443", http.StatusOK},
		{"shared host", "api.example.com", http.StatusOK},
		{"mismatched project host", otherHost, http.StatusForbidden},
		{"invalid label under project domain", "not-a-project." + domain, http.StatusForbidden},
		{"bare project domain", domain, http.StatusForbidden},
	}

	for credName, headers := range credentials {
		for _, tc := range cases {
			t.Run(credName+"/"+tc.name, func(t *testing.T) {
				t.Parallel()

				store := &APIStore{
					config:        cfg.Config{ProjectControlPlaneHostDomain: domain, EnforceProjectHost: true},
					authService:   &identityLookups{team: &types.Team{Team: &teamdata.Team{ID: teamID}}, userID: userID},
					projectTokens: projectTokens,
				}
				r := gin.New()
				r.Use(middleware.OapiRequestValidatorWithOptions(spec, &middleware.Options{
					ErrorHandler: func(c *gin.Context, message string, fallbackStatusCode int) {
						c.String(max(c.Writer.Status(), fallbackStatusCode), message)
					},
					Options: openapi3filter.Options{
						AuthenticationFunc: auth.CreateAuthenticationFunc([]auth.Authenticator{
							auth.NewApiKeyAuthenticator(store.GetTeamFromAPIKey),
							auth.NewProjectTokenAuthenticator(store.GetTeamFromProjectToken),
							auth.NewAuthProviderBearerAuthenticator(store.GetUserIDFromAuthProviderToken),
							auth.NewAuthProviderTeamAuthenticator(store.GetTeamFromAuthProviderToken),
						}, nil),
					},
				}))
				r.GET("/sandboxes", func(c *gin.Context) {
					c.String(http.StatusOK, auth.MustGetTeamID(c).String())
				})

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sandboxes", nil)
				req.Host = tc.host
				for k, v := range headers {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, req)

				assert.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
				if tc.wantStatus == http.StatusOK {
					assert.Equal(t, teamID.String(), rec.Body.String())
				} else {
					assert.Contains(t, rec.Body.String(), "Host does not match this project")
				}
			})
		}
	}

	t.Run("log-only mode allows mismatched project host", func(t *testing.T) {
		t.Parallel()

		store := &APIStore{
			config:        cfg.Config{ProjectControlPlaneHostDomain: domain, EnforceProjectHost: false},
			authService:   &identityLookups{team: &types.Team{Team: &teamdata.Team{ID: teamID}}, userID: userID},
			projectTokens: projectTokens,
		}
		r := gin.New()
		r.Use(middleware.OapiRequestValidatorWithOptions(spec, &middleware.Options{
			ErrorHandler: func(c *gin.Context, message string, fallbackStatusCode int) {
				c.String(max(c.Writer.Status(), fallbackStatusCode), message)
			},
			Options: openapi3filter.Options{
				AuthenticationFunc: auth.CreateAuthenticationFunc([]auth.Authenticator{
					auth.NewApiKeyAuthenticator(store.GetTeamFromAPIKey),
				}, nil),
			},
		}))
		r.GET("/sandboxes", func(c *gin.Context) {
			c.String(http.StatusOK, auth.MustGetTeamID(c).String())
		})

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sandboxes", nil)
		req.Host = otherHost
		req.Header.Set(auth.HeaderAPIKey, "e2b_test_key")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, teamID.String(), rec.Body.String())
	})
}
