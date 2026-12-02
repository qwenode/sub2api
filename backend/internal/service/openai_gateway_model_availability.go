package service

import (
	"context"
	"strings"
	"time"
)

func (s *OpenAIGatewayService) DiagnoseModelAvailabilityForPlatform(
	ctx context.Context,
	groupID *int64,
	requestedModel string,
	platform string,
) ModelAvailabilityDiagnosis {
	if s == nil {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}
	requestedModel = strings.TrimSpace(requestedModel)
	if requestedModel == "" {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}
	if s.accountRepo == nil {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}

	platform = NormalizeOpenAICompatiblePlatform(platform)
	queryGroupID := groupID
	includeGrouped := false
	ctx = withSimpleGroupModelScope(ensureSimpleGroupRoutingPolicy(ctx, s.cfg, s.settingService, groupID))
	if _, simple := simpleGroupRouting(ctx); simple {
		queryGroupID = nil
		includeGrouped = true
	}
	accounts, err := s.accountRepo.ListModelAvailabilityCandidates(
		ctx,
		queryGroupID,
		[]string{platform},
		includeGrouped,
	)
	if err != nil {
		return ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}
	}

	diag := ModelAvailabilityDiagnosis{}
	accounts = filterSimpleGroupPool(ctx, accounts)
	var earliestRecovery time.Duration
	// A supporting account with no persisted cooldown is waiting on a runtime
	// filter (quota, RPM, window cost, ...) whose recovery time is unknown, so
	// the pool-level hint must be omitted rather than inflated by a cooling peer.
	hasUncooledCandidate := false
	for i := range accounts {
		diag.HasAccountsInPool = true
		if isRetiredOpenAISubscriptionModel(&accounts[i], resolveOpenAIAccountUpstreamModelForRequest(&accounts[i], requestedModel, false)) {
			diag.HasRetiredSubscriptionModel = true
		}
		if accounts[i].IsModelSupported(requestedModel) {
			diag.HasModelSupport = true
			if remaining := accountCooldownRemaining(ctx, &accounts[i], requestedModel); remaining > 0 {
				if earliestRecovery == 0 || remaining < earliestRecovery {
					earliestRecovery = remaining
				}
			} else {
				hasUncooledCandidate = true
			}
		}
	}
	if hasUncooledCandidate {
		earliestRecovery = 0
	}
	diag.RetryAfterSeconds = ceilRetryAfterSeconds(earliestRecovery, DownstreamRetryAfterMaxSeconds(s.cfg))
	return diag
}
