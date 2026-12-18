package handlers

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	sharedauth "github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	trustbindings "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management/clienttests"
)

// The backend is another service, so these cover what this side owns: the
// caller's project and user reach the contract, a contract answer becomes the
// documented response, and a backend failure is translated.

func newTrustBindingsRequest(t *testing.T, method, target, body string) (*gin.Context, *httptest.ResponseRecorder, uuid.UUID, uuid.UUID) {
	t.Helper()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	projectID, userID := uuid.New(), uuid.New()
	sharedauth.SetTeamInfoForTest(t, c, &types.Team{Team: &dbtypes.Team{ID: projectID}})
	sharedauth.SetUserIDForTest(t, c, userID)

	return c, recorder, projectID, userID
}

func TestTrustBindingsWithoutBackend(t *testing.T) {
	t.Parallel()

	store := &APIStore{}
	for name, call := range map[string]func(*gin.Context){
		"list":       store.GetTrustBindings,
		"create":     store.PostTrustBindings,
		"check":      store.PostTrustBindingsCheck,
		"delete":     func(c *gin.Context) { store.DeleteTrustBindingsBindingID(c, "tb_x") },
		"admin list": func(c *gin.Context) { store.GetAdminTeamsTeamIDTrustBindings(c, uuid.New()) },
		"admin delete": func(c *gin.Context) {
			store.DeleteAdminTeamsTeamIDTrustBindingsBindingID(c, uuid.New(), "tb_x")
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, recorder, _, _ := newTrustBindingsRequest(t, http.MethodGet, "/trust-bindings", "{}")
			call(c)
			assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)
		})
	}
}

func TestPostTrustBindingsSendsProjectAndActor(t *testing.T) {
	t.Parallel()

	backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
	store := &APIStore{trustBindings: backend}
	c, recorder, projectID, userID := newTrustBindingsRequest(t, http.MethodPost, "/trust-bindings",
		`{"provider":"google","issuer":"https://accounts.google.com","claims":{"sub":"100000000000000000001"}}`)
	createdAt := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	backend.EXPECT().CreateTrustBinding(mock.Anything, mock.MatchedBy(func(req *trustbindings.CreateTrustBindingRequest) bool {
		return req.GetProjectId() == projectID.String() &&
			req.GetUserId() == userID.String() &&
			req.GetProvider() == "google" &&
			req.GetIssuer() == "https://accounts.google.com" &&
			req.GetClaims()["sub"] == "100000000000000000001"
	})).Return(trustbindings.CreateTrustBindingResponse_builder{
		Binding: trustbindings.TrustBinding_builder{
			BindingId: "tb_abc",
			ProjectId: projectID.String(),
			Provider:  "google",
			Issuer:    "https://accounts.google.com",
			Claims:    map[string]string{"sub": "100000000000000000001"},
			CreatedAt: timestamppb.New(createdAt),
		}.Build(),
	}.Build(), nil)

	store.PostTrustBindings(c)

	require.Equal(t, http.StatusCreated, recorder.Code, recorder.Body.String())
	assert.JSONEq(t, `{
		"id": "tb_abc",
		"provider": "google",
		"issuer": "https://accounts.google.com",
		"claims": {"sub": "100000000000000000001"},
		"createdAt": "2026-12-16T12:00:00Z"
	}`, recorder.Body.String())
}

func TestPostTrustBindingsCheckOutcomes(t *testing.T) {
	t.Parallel()

	actual := "team_other"
	for _, tt := range []struct {
		name     string
		response *trustbindings.CheckTrustClaimsResponse
		want     string
	}{
		{
			name: "matched",
			response: trustbindings.CheckTrustClaimsResponse_builder{
				Outcome:          trustbindings.CheckOutcome_CHECK_OUTCOME_MATCHED,
				MatchedBindingId: "tb_a",
			}.Build(),
			want: `{"outcome":"matched","bindingID":"tb_a"}`,
		},
		{
			name: "unknown issuer",
			response: trustbindings.CheckTrustClaimsResponse_builder{
				Outcome: trustbindings.CheckOutcome_CHECK_OUTCOME_UNKNOWN_ISSUER,
			}.Build(),
			want: `{"outcome":"unknown_issuer"}`,
		},
		{
			name: "no match",
			response: trustbindings.CheckTrustClaimsResponse_builder{
				Outcome: trustbindings.CheckOutcome_CHECK_OUTCOME_NO_MATCH,
				Candidates: []*trustbindings.CheckCandidate{trustbindings.CheckCandidate_builder{
					BindingId: "tb_a",
					Mismatches: []*trustbindings.ClaimMismatch{
						trustbindings.ClaimMismatch_builder{Claim: "owner_id", Expected: "team_acme", Actual: &actual}.Build(),
						trustbindings.ClaimMismatch_builder{Claim: "project_id", Expected: "prj_a"}.Build(),
					},
				}.Build()},
			}.Build(),
			want: `{"outcome":"no_match","candidates":[{"bindingID":"tb_a","mismatches":[
				{"claim":"owner_id","expected":"team_acme","actual":"team_other"},
				{"claim":"project_id","expected":"prj_a"}
			]}]}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
			store := &APIStore{trustBindings: backend}
			c, recorder, projectID, _ := newTrustBindingsRequest(t, http.MethodPost, "/trust-bindings/check",
				`{"claims":{"iss":"https://oidc.vercel.com/acme","owner_id":"team_other"}}`)
			backend.EXPECT().CheckTrustClaims(mock.Anything, mock.MatchedBy(func(req *trustbindings.CheckTrustClaimsRequest) bool {
				return req.GetProjectId() == projectID.String() && req.GetClaims()["owner_id"] == "team_other"
			})).Return(tt.response, nil)

			store.PostTrustBindingsCheck(c)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			assert.JSONEq(t, tt.want, recorder.Body.String())
		})
	}
}

func TestTrustBindingsBackendErrors(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		code       codes.Code
		wantStatus int
	}{
		{codes.FailedPrecondition, http.StatusForbidden},
		{codes.AlreadyExists, http.StatusConflict},
		{codes.NotFound, http.StatusNotFound},
		{codes.InvalidArgument, http.StatusBadRequest},
		{codes.Unavailable, http.StatusServiceUnavailable},
		{codes.Internal, http.StatusInternalServerError},
	} {
		t.Run(tt.code.String(), func(t *testing.T) {
			t.Parallel()
			backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
			store := &APIStore{trustBindings: backend}
			c, recorder, _, _ := newTrustBindingsRequest(t, http.MethodDelete, "/trust-bindings/tb_a", "")
			backend.EXPECT().DeleteTrustBinding(mock.Anything, mock.Anything).
				Return(nil, status.Error(tt.code, "backend detail: connection to 10.0.0.1 refused"))

			store.DeleteTrustBindingsBindingID(c, "tb_a")

			assert.Equal(t, tt.wantStatus, recorder.Code)
			if tt.code != codes.InvalidArgument {
				assert.NotContains(t, recorder.Body.String(), "10.0.0.1", "only an invalid request passes the backend's message on")
			}
		})
	}
}

// The admin routes carry no signed-in member and no resolved team: the team
// comes from the path, and the backend records a staff actor.
func TestAdminTrustBindingsUseThePathTeamAndAStaffActor(t *testing.T) {
	t.Parallel()

	backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
	store := &APIStore{trustBindings: backend}
	teamID := uuid.New()
	backend.EXPECT().ListTrustBindings(mock.Anything, mock.MatchedBy(func(req *trustbindings.ListTrustBindingsRequest) bool {
		return req.GetProjectId() == teamID.String()
	})).Return(trustbindings.ListTrustBindingsResponse_builder{
		Bindings: []*trustbindings.TrustBinding{trustbindings.TrustBinding_builder{
			BindingId: "tb_abc",
			ProjectId: teamID.String(),
			Provider:  "vercel",
			Issuer:    "https://oidc.vercel.com/acme",
			Claims:    map[string]string{"owner_id": "team_1", "project_id": "prj_1"},
			CreatedAt: timestamppb.New(time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)),
		}.Build()},
	}.Build(), nil)
	backend.EXPECT().DeleteTrustBinding(mock.Anything, mock.MatchedBy(func(req *trustbindings.DeleteTrustBindingRequest) bool {
		return req.GetProjectId() == teamID.String() &&
			req.GetBindingId() == "tb_abc" &&
			req.GetStaff() == trustBindingsAdminActor &&
			!req.HasUserId()
	})).Return(&trustbindings.DeleteTrustBindingResponse{}, nil)

	listRecorder := httptest.NewRecorder()
	list, _ := gin.CreateTestContext(listRecorder)
	list.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/admin/teams/"+teamID.String()+"/trust-bindings", nil)
	store.GetAdminTeamsTeamIDTrustBindings(list, teamID)
	require.Equal(t, http.StatusOK, listRecorder.Code, listRecorder.Body.String())
	assert.JSONEq(t, `[{"id":"tb_abc","provider":"vercel","issuer":"https://oidc.vercel.com/acme",
		"claims":{"owner_id":"team_1","project_id":"prj_1"},"createdAt":"2026-12-16T12:00:00Z"}]`, listRecorder.Body.String())

	deleteRecorder := httptest.NewRecorder()
	del, _ := gin.CreateTestContext(deleteRecorder)
	del.Request = httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/admin/teams/"+teamID.String()+"/trust-bindings/tb_abc", nil)
	store.DeleteAdminTeamsTeamIDTrustBindingsBindingID(del, teamID, "tb_abc")
	assert.Equal(t, http.StatusNoContent, del.Writer.Status(), deleteRecorder.Body.String())
}

func TestGetTrustBindingsProjectsEachBinding(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 12, 16, 12, 0, 0, 0, time.FixedZone("PST", -8*60*60))
	for _, tt := range []struct {
		name     string
		bindings []*trustbindings.TrustBinding
		want     string
	}{
		{
			name: "no bindings",
			want: `[]`,
		},
		{
			name: "one binding",
			bindings: []*trustbindings.TrustBinding{trustbindings.TrustBinding_builder{
				BindingId: "tb_abc",
				Provider:  "vercel",
				Issuer:    "https://oidc.vercel.com/acme",
				Claims:    map[string]string{"owner_id": "team_acme", "project_id": "prj_a"},
				CreatedAt: timestamppb.New(createdAt),
			}.Build()},
			want: `[{
				"id": "tb_abc",
				"provider": "vercel",
				"issuer": "https://oidc.vercel.com/acme",
				"claims": {"owner_id": "team_acme", "project_id": "prj_a"},
				"createdAt": "2026-12-16T20:00:00Z"
			}]`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
			store := &APIStore{trustBindings: backend}
			c, recorder, projectID, _ := newTrustBindingsRequest(t, http.MethodGet, "/trust-bindings", "")
			backend.EXPECT().ListTrustBindings(mock.Anything, mock.MatchedBy(func(req *trustbindings.ListTrustBindingsRequest) bool {
				return req.GetProjectId() == projectID.String()
			})).Return(trustbindings.ListTrustBindingsResponse_builder{Bindings: tt.bindings}.Build(), nil)

			store.GetTrustBindings(c)

			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			assert.JSONEq(t, tt.want, recorder.Body.String())
		})
	}
}

func TestDeleteTrustBindingSendsProjectAndMember(t *testing.T) {
	t.Parallel()

	backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
	store := &APIStore{trustBindings: backend}
	c, _, projectID, userID := newTrustBindingsRequest(t, http.MethodDelete, "/trust-bindings/tb_abc", "")
	backend.EXPECT().DeleteTrustBinding(mock.Anything, mock.MatchedBy(func(req *trustbindings.DeleteTrustBindingRequest) bool {
		return req.GetProjectId() == projectID.String() &&
			req.GetBindingId() == "tb_abc" &&
			req.HasUserId() && req.GetUserId() == userID.String() &&
			!req.HasStaff()
	})).Return(trustbindings.DeleteTrustBindingResponse_builder{}.Build(), nil)

	store.DeleteTrustBindingsBindingID(c, "tb_abc")

	// c.Status sets the writer's status without writing a body, so the
	// recorder never sees it.
	assert.Equal(t, http.StatusNoContent, c.Writer.Status())
}
