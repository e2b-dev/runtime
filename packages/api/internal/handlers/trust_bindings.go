package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	openapi_types "github.com/oapi-codegen/runtime/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	sharedgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	trustbindings "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	trustBindingsReadinessService = "readiness"
	// The staff actor the admin routes name. An administrative credential
	// names no staff member.
	trustBindingsAdminActor = "admin-api"

	trustBindingsUnavailable = "Keyless access is not available"
	trustBindingsGateClosed  = "Keyless access is not enabled for this project"
	trustBindingNotFound     = "Trust binding not found"
	trustBindingExists       = "The project already trusts this workload"
	trustBindingsInvalid     = "Invalid trust binding request"
)

// newTrustBindingsClient dials the trust binding backend. Calls go only to a
// replica whose readiness health reports SERVING.
func newTrustBindingsClient(address string, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	return sharedgrpc.NewReadinessBalancedClient(address, creds, trustBindingsReadinessService, "trust bindings")
}

// trustBindingsBackend resolves the caller's project and the backend
// together; either one missing answers before any work.
func (a *APIStore) trustBindingsBackend(c *gin.Context) (uuid.UUID, bool) {
	if a.trustBindings == nil {
		a.sendAPIStoreError(c, http.StatusServiceUnavailable, trustBindingsUnavailable)

		return uuid.Nil, false
	}

	team := auth.MustGetTeamInfo(c)
	telemetry.SetAttributes(c.Request.Context(), telemetry.WithTeamID(team.ID.String()))

	return team.ID, true
}

func (a *APIStore) GetTrustBindings(c *gin.Context) {
	projectID, ok := a.trustBindingsBackend(c)
	if !ok {
		return
	}

	a.listTrustBindings(c, projectID)
}

// GetAdminTeamsTeamIDTrustBindings lists a team's bindings for staff. Like
// the admin API key routes, it does not resolve the team, so it also answers
// for a banned team.
func (a *APIStore) GetAdminTeamsTeamIDTrustBindings(c *gin.Context, teamID openapi_types.UUID) {
	if a.trustBindings == nil {
		a.sendAPIStoreError(c, http.StatusServiceUnavailable, trustBindingsUnavailable)

		return
	}
	telemetry.SetAttributes(c.Request.Context(), telemetry.WithTeamID(teamID.String()))

	a.listTrustBindings(c, teamID)
}

func (a *APIStore) listTrustBindings(c *gin.Context, projectID uuid.UUID) {
	response, err := a.trustBindings.ListTrustBindings(c.Request.Context(), trustbindings.ListTrustBindingsRequest_builder{
		ProjectId: projectID.String(),
	}.Build())
	if err != nil {
		a.sendTrustBindingsError(c, err, "Failed to list trust bindings")

		return
	}

	bindings := make([]api.TrustBinding, 0, len(response.GetBindings()))
	for _, binding := range response.GetBindings() {
		bindings = append(bindings, api.TrustBinding{
			Id:        binding.GetBindingId(),
			Provider:  api.TrustBindingProvider(binding.GetProvider()),
			Issuer:    binding.GetIssuer(),
			Claims:    binding.GetClaims(),
			CreatedAt: binding.GetCreatedAt().AsTime().UTC(),
		})
	}

	c.JSON(http.StatusOK, bindings)
}

func (a *APIStore) PostTrustBindings(c *gin.Context) {
	ctx := c.Request.Context()
	projectID, ok := a.trustBindingsBackend(c)
	if !ok {
		return
	}

	var body api.NewTrustBinding
	if err := c.ShouldBindJSON(&body); err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, trustBindingsInvalid)

		return
	}

	response, err := a.trustBindings.CreateTrustBinding(ctx, trustbindings.CreateTrustBindingRequest_builder{
		ProjectId: projectID.String(),
		UserId:    auth.MustGetUserID(c).String(),
		Provider:  string(body.Provider),
		Issuer:    body.Issuer,
		Claims:    body.Claims,
	}.Build())
	if err != nil {
		a.sendTrustBindingsError(c, err, "Failed to create trust binding")

		return
	}

	binding := response.GetBinding()
	c.JSON(http.StatusCreated, api.TrustBinding{
		Id:        binding.GetBindingId(),
		Provider:  api.TrustBindingProvider(binding.GetProvider()),
		Issuer:    binding.GetIssuer(),
		Claims:    binding.GetClaims(),
		CreatedAt: binding.GetCreatedAt().AsTime().UTC(),
	})
}

func (a *APIStore) DeleteTrustBindingsBindingID(c *gin.Context, bindingID string) {
	projectID, ok := a.trustBindingsBackend(c)
	if !ok {
		return
	}

	userID := auth.MustGetUserID(c).String()
	a.deleteTrustBinding(c, trustbindings.DeleteTrustBindingRequest_builder{
		ProjectId: projectID.String(),
		UserId:    &userID,
		BindingId: bindingID,
	}.Build())
}

// DeleteAdminTeamsTeamIDTrustBindingsBindingID deletes a team's binding for
// staff. The administrative credential names no staff member, so the backend
// records the admin route as the actor; the staff tool records the person.
func (a *APIStore) DeleteAdminTeamsTeamIDTrustBindingsBindingID(c *gin.Context, teamID openapi_types.UUID, bindingID string) {
	if a.trustBindings == nil {
		a.sendAPIStoreError(c, http.StatusServiceUnavailable, trustBindingsUnavailable)

		return
	}
	telemetry.SetAttributes(c.Request.Context(), telemetry.WithTeamID(teamID.String()))

	staff := trustBindingsAdminActor
	a.deleteTrustBinding(c, trustbindings.DeleteTrustBindingRequest_builder{
		ProjectId: teamID.String(),
		Staff:     &staff,
		BindingId: bindingID,
	}.Build())
}

func (a *APIStore) deleteTrustBinding(c *gin.Context, request *trustbindings.DeleteTrustBindingRequest) {
	_, err := a.trustBindings.DeleteTrustBinding(c.Request.Context(), request)
	if err != nil {
		a.sendTrustBindingsError(c, err, "Failed to delete trust binding")

		return
	}

	c.Status(http.StatusNoContent)
}

// PostTrustBindingsCheck takes a token's decoded claims, never the token,
// and answers what an exchange of a valid token with them would do.
func (a *APIStore) PostTrustBindingsCheck(c *gin.Context) {
	ctx := c.Request.Context()
	projectID, ok := a.trustBindingsBackend(c)
	if !ok {
		return
	}

	var body api.TrustClaimsCheck
	if err := c.ShouldBindJSON(&body); err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, trustBindingsInvalid)

		return
	}

	response, err := a.trustBindings.CheckTrustClaims(ctx, trustbindings.CheckTrustClaimsRequest_builder{
		ProjectId: projectID.String(),
		Claims:    body.Claims,
	}.Build())
	if err != nil {
		a.sendTrustBindingsError(c, err, "Failed to check claims")

		return
	}

	result := api.TrustClaimsCheckResult{}
	switch response.GetOutcome() {
	case trustbindings.CheckOutcome_CHECK_OUTCOME_MATCHED:
		bindingID := response.GetMatchedBindingId()
		result.Outcome = api.Matched
		result.BindingID = &bindingID
	case trustbindings.CheckOutcome_CHECK_OUTCOME_UNKNOWN_ISSUER:
		result.Outcome = api.UnknownIssuer
	case trustbindings.CheckOutcome_CHECK_OUTCOME_NO_MATCH:
		candidates := make([]api.TrustClaimsCheckCandidate, 0, len(response.GetCandidates()))
		for _, candidate := range response.GetCandidates() {
			mismatches := make([]api.TrustClaimMismatch, 0, len(candidate.GetMismatches()))
			for _, mismatch := range candidate.GetMismatches() {
				m := api.TrustClaimMismatch{Claim: mismatch.GetClaim(), Expected: mismatch.GetExpected()}
				if mismatch.HasActual() {
					actual := mismatch.GetActual()
					m.Actual = &actual
				}
				mismatches = append(mismatches, m)
			}
			candidates = append(candidates, api.TrustClaimsCheckCandidate{
				BindingID:  candidate.GetBindingId(),
				Mismatches: mismatches,
			})
		}
		result.Outcome = api.NoMatch
		result.Candidates = &candidates
	default:
		a.sendTrustBindingsError(c, status.Error(codes.Internal, "unknown check outcome"), "Failed to check claims")

		return
	}

	c.JSON(http.StatusOK, result)
}

// sendTrustBindingsError is the public error contract of the backend: only
// the outcomes a caller can act on keep their identity.
func (a *APIStore) sendTrustBindingsError(c *gin.Context, err error, fallback string) {
	code, message := trustBindingsStatus(err, fallback)
	a.sendAPIStoreError(c, code, message)
	if code >= http.StatusInternalServerError {
		telemetry.ReportCriticalError(c.Request.Context(), fallback, err)

		return
	}
	telemetry.ReportErrorByCode(c.Request.Context(), code, message, err)
}

func trustBindingsStatus(err error, fallback string) (int, string) {
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return http.StatusInternalServerError, fallback
	}

	switch grpcStatus.Code() {
	case codes.InvalidArgument:
		if rendered, found := validationMessage(grpcStatus); found {
			return http.StatusBadRequest, rendered
		}

		return http.StatusBadRequest, grpcStatus.Message()
	case codes.FailedPrecondition:
		return http.StatusForbidden, trustBindingsGateClosed
	case codes.AlreadyExists:
		return http.StatusConflict, trustBindingExists
	case codes.NotFound:
		return http.StatusNotFound, trustBindingNotFound
	case codes.Unavailable, codes.DeadlineExceeded:
		return http.StatusServiceUnavailable, trustBindingsUnavailable
	default:
		return http.StatusInternalServerError, fallback
	}
}
