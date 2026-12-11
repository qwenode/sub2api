package service

import (
	"context"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
)

func (s *GatewayService) DiagnoseAccountRequestReasons(ctx context.Context, account *Account, platform, model string, groupID *int64) []string {
	if s == nil || account == nil {
		return nil
	}
	var codes []string
	useMixed := platform == PlatformAnthropic || platform == PlatformGemini
	if platform != "" && isPlatformFilteredForSelection(account, platform, useMixed) {
		codes = append(codes, SchedulingReasonPlatformMismatch)
	}
	if model != "" && !s.isModelSupportedByAccountWithContext(ctx, account, model) {
		codes = append(codes, SchedulingReasonModelNotSupported)
	}
	if model != "" && !s.isAccountSchedulableForModelSelection(ctx, account, model) {
		codes = append(codes, SchedulingReasonModelScopeMismatch)
	}
	if groupID != nil && s.needsUpstreamChannelRestrictionCheck(ctx, groupID) &&
		s.isUpstreamModelRestrictedByChannel(ctx, *groupID, account, model) {
		codes = append(codes, SchedulingReasonChannelUpstreamRestricted)
	}
	if !s.isAccountSchedulableForWindowCost(ctx, account, false) {
		codes = append(codes, SchedulingReasonWindowCostBlocked)
	}
	if !s.isAccountSchedulableForRPM(ctx, account, false) {
		codes = append(codes, SchedulingReasonRPMBlocked)
	}
	if vetoed, reason := openAIProfitControlVetoReason(ctx, account); vetoed {
		codes = append(codes, reason)
	}
	return codes
}

func (s *OpenAIGatewayService) DiagnoseAccountRequestReasons(ctx context.Context, account *Account, req OpenAIAccountScheduleRequest) []string {
	if s == nil || account == nil {
		return nil
	}
	var codes []string
	platform := NormalizeOpenAICompatiblePlatform(req.Platform)
	if req.Platform != "" && (account.Platform != platform || !account.IsOpenAICompatible()) {
		codes = append(codes, SchedulingReasonPlatformMismatch)
	}
	if s.isOpenAIAccountRequestRuntimeBlocked(account, req.RequestedModel) {
		codes = append(codes, SchedulingReasonRuntimeBlocked)
	}
	if req.GroupID != nil && s.needsUpstreamChannelRestrictionCheck(ctx, req.GroupID) &&
		s.isUpstreamModelRestrictedByChannel(ctx, *req.GroupID, account, req.RequestedModel, req.RequireCompact) {
		codes = append(codes, SchedulingReasonChannelUpstreamRestricted)
	}
	if scheduler, ok := s.getOpenAIAccountScheduler(ctx).(*defaultOpenAIAccountScheduler); ok && scheduler != nil {
		if compatible, reason := scheduler.isAccountRequestCompatibleReason(ctx, account, req); !compatible && reason != "" {
			codes = append(codes, reason)
		}
		if !scheduler.isAccountTransportCompatible(account, req.RequiredTransport) {
			codes = append(codes, SchedulingReasonTransportIncompatible)
		}
		return codes
	}
	if reason := openAICompatibleAccountEligibilityFailureReason(ctx, account, req.Platform, req.RequestedModel, req.RequireCompact, req.RequiredCapability); reason != "" {
		codes = append(codes, reason)
	}
	return codes
}

func mergeSchedulingAccountReasons(account *Account, now time.Time, requestCodes []string) []SchedulingReason {
	codes := make([]string, 0, 8)
	for _, reason := range ClassifyAccountStatusReasons(account, now) {
		codes = append(codes, reason.Code)
	}
	codes = append(codes, requestCodes...)
	return NormalizeSchedulingReasons(codes)
}

func applySchedulingSnapshotEligibility(result *SchedulingAccountDiagnostics) {
	if result == nil {
		return
	}
	hasSnapshot := false
	for _, source := range result.Coverage.Sources {
		if source == SchedulingDiagnosticsSourceSnapshot {
			hasSnapshot = true
			break
		}
	}
	if !hasSnapshot {
		return
	}
	if !result.Snapshot.Ready {
		result.Reasons = NormalizeSchedulingReasons(append(reasonCodes(result.Reasons), SchedulingReasonSnapshotNotReady))
	}
	if !result.Snapshot.Active {
		result.Reasons = NormalizeSchedulingReasons(append(reasonCodes(result.Reasons), SchedulingReasonSnapshotInactive))
	}
	if !result.Snapshot.InSnapshot {
		result.Reasons = NormalizeSchedulingReasons(append(reasonCodes(result.Reasons), SchedulingReasonNotInSnapshot))
	}
	result.Participation.CurrentlyEligible = len(result.Reasons) == 0
}

func accountUsesOpenAIGateway(account *Account, platform string) bool {
	if account != nil && account.IsOpenAICompatible() {
		return true
	}
	return domain.UsesOpenAIGateway(platform)
}
