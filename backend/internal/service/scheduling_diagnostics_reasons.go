package service

import (
	"sort"
	"strings"
	"time"
)

const (
	SchedulingReasonNotSchedulable            = "not_schedulable"
	SchedulingReasonRateLimited               = "rate_limited"
	SchedulingReasonOverloaded                = "overloaded"
	SchedulingReasonTempUnschedulable         = "temp_unschedulable"
	SchedulingReasonPlatformMismatch          = "platform_mismatch"
	SchedulingReasonModelNotSupported         = "model_not_supported"
	SchedulingReasonModelScopeMismatch        = "model_scope_mismatch"
	SchedulingReasonChannelUpstreamRestricted = "channel_upstream_restricted"
	SchedulingReasonWindowCostBlocked         = "window_cost_blocked"
	SchedulingReasonRPMBlocked                = "rpm_blocked"
	SchedulingReasonPrivacyNotSet             = "privacy_not_set"
	SchedulingReasonRuntimeBlocked            = "runtime_blocked"
	SchedulingReasonProxyStreamQuarantined    = "proxy_stream_quarantined"
	SchedulingReasonQuotaAutoPause            = "quota_auto_pause"
	SchedulingReasonShadowParentUnhealthy     = "shadow_parent_unhealthy"
	SchedulingReasonCapabilityMismatch        = "capability_mismatch"
	SchedulingReasonTransportIncompatible     = "transport_incompatible"
	SchedulingReasonSessionLimit              = "session_limit"
	SchedulingReasonWaitQueueFull             = "wait_queue_full"
	SchedulingReasonProfitControlVeto         = "profit_control_veto"
	SchedulingReasonGrokFreeQuotaSoftGate     = "grok_free_quota_soft_gate"
	SchedulingReasonGrokTeamModelRateLimit    = "grok_team_model_rate_limit"
	SchedulingReasonGrokModelQuotaBlock       = "grok_model_quota_block"
	SchedulingReasonExcluded                  = "excluded"
	SchedulingReasonSnapshotNotReady          = "snapshot_not_ready"
	SchedulingReasonSnapshotInactive          = "snapshot_inactive"
	SchedulingReasonNotInSnapshot             = "not_in_snapshot"
)

const (
	schedulingReasonQuotaAutoPausePrefix = "quota_auto_pause"
	schedulingReasonGrokPrefix           = "grok_"
)

var schedulingReasonMessages = map[string]string{
	SchedulingReasonNotSchedulable:            "Account is not currently schedulable",
	SchedulingReasonRateLimited:               "Account is in a rate-limit cooldown",
	SchedulingReasonOverloaded:                "Account is in an overload cooldown",
	SchedulingReasonTempUnschedulable:         "Account is temporarily unschedulable",
	SchedulingReasonPlatformMismatch:          "Account platform does not match the request",
	SchedulingReasonModelNotSupported:         "Account does not support the requested model",
	SchedulingReasonModelScopeMismatch:        "Account is blocked for the requested model scope",
	SchedulingReasonChannelUpstreamRestricted: "Account is restricted by the group's upstream channel",
	SchedulingReasonWindowCostBlocked:         "Account exceeds the window cost limit",
	SchedulingReasonRPMBlocked:                "Account exceeds the RPM limit",
	SchedulingReasonPrivacyNotSet:             "Account privacy mode is not set",
	SchedulingReasonRuntimeBlocked:            "Account is blocked by runtime policy",
	SchedulingReasonProxyStreamQuarantined:    "Account proxy stream is quarantined",
	SchedulingReasonQuotaAutoPause:            "Account is auto-paused by quota",
	SchedulingReasonShadowParentUnhealthy:     "Shadow parent account is unhealthy",
	SchedulingReasonCapabilityMismatch:        "Account lacks the required capability",
	SchedulingReasonTransportIncompatible:     "Account transport is incompatible with the request",
	SchedulingReasonSessionLimit:              "Account session limit is reached",
	SchedulingReasonWaitQueueFull:             "Account wait queue is full",
	SchedulingReasonProfitControlVeto:         "Account was vetoed by profit control",
	SchedulingReasonGrokFreeQuotaSoftGate:     "Grok free-quota soft gate filtered the pool",
	SchedulingReasonGrokTeamModelRateLimit:    "Grok team model rate limit filtered the pool",
	SchedulingReasonGrokModelQuotaBlock:       "Grok model quota blocked the pool",
	SchedulingReasonExcluded:                  "Account was excluded from this request",
	SchedulingReasonSnapshotNotReady:          "Scheduling snapshot is not ready",
	SchedulingReasonSnapshotInactive:          "Scheduling snapshot is not active",
	SchedulingReasonNotInSnapshot:             "Account is not in the active scheduling snapshot",
}

var schedulingReasonAliases = map[string]string{
	"unschedulable":               SchedulingReasonNotSchedulable,
	"generic_unschedulable":       SchedulingReasonNotSchedulable,
	"account_nil":                 SchedulingReasonNotSchedulable,
	"ineligible":                  SchedulingReasonNotSchedulable,
	"platform_filtered":           SchedulingReasonPlatformMismatch,
	"model_unsupported":           SchedulingReasonModelNotSupported,
	"account_model_not_owned":     SchedulingReasonModelNotSupported,
	"channel_restricted":          SchedulingReasonChannelUpstreamRestricted,
	"model_rate_limited":          SchedulingReasonModelScopeMismatch,
	"profit_threshold":            SchedulingReasonProfitControlVeto,
	"profit_invalid_account_rate": SchedulingReasonProfitControlVeto,
	"compact_unsupported":         SchedulingReasonCapabilityMismatch,
	"image_size_tier_unsupported": SchedulingReasonCapabilityMismatch,
}

func KnownSchedulingReasonCodes() []string {
	codes := make([]string, 0, len(schedulingReasonMessages))
	for code := range schedulingReasonMessages {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	return codes
}

func NormalizeSchedulingReasonCode(code string) string {
	code = strings.TrimSpace(code)
	if code == "" {
		return ""
	}
	if mapped, ok := schedulingReasonAliases[code]; ok {
		return mapped
	}
	if _, ok := schedulingReasonMessages[code]; ok {
		return code
	}
	if strings.HasPrefix(code, schedulingReasonQuotaAutoPausePrefix) {
		return code
	}
	if strings.HasPrefix(code, schedulingReasonGrokPrefix) {
		return code
	}
	return code
}

func SchedulingReasonMessage(code string) string {
	code = NormalizeSchedulingReasonCode(code)
	if code == "" {
		return ""
	}
	if message, ok := schedulingReasonMessages[code]; ok {
		return message
	}
	if strings.HasPrefix(code, schedulingReasonQuotaAutoPausePrefix) {
		return schedulingReasonMessages[SchedulingReasonQuotaAutoPause]
	}
	if strings.HasPrefix(code, schedulingReasonGrokPrefix) {
		return "Grok scheduling gate filtered the pool"
	}
	return code
}

func NewSchedulingReason(code string) SchedulingReason {
	normalized := NormalizeSchedulingReasonCode(code)
	return SchedulingReason{
		Code:    normalized,
		Message: SchedulingReasonMessage(normalized),
	}
}

func NormalizeSchedulingReasons(codes []string) []SchedulingReason {
	if len(codes) == 0 {
		return []SchedulingReason{}
	}
	seen := make(map[string]struct{}, len(codes))
	normalized := make([]string, 0, len(codes))
	for _, code := range codes {
		code = NormalizeSchedulingReasonCode(code)
		if code == "" {
			continue
		}
		if _, ok := seen[code]; ok {
			continue
		}
		seen[code] = struct{}{}
		normalized = append(normalized, code)
	}
	sort.Strings(normalized)
	out := make([]SchedulingReason, 0, len(normalized))
	for _, code := range normalized {
		out = append(out, NewSchedulingReason(code))
	}
	return out
}

func ClassifyAccountStatusReasons(account *Account, now time.Time) []SchedulingReason {
	if account == nil {
		return []SchedulingReason{NewSchedulingReason(SchedulingReasonNotSchedulable)}
	}
	if now.IsZero() {
		now = time.Now()
	}
	var codes []string
	if !account.IsActive() || !account.Schedulable {
		codes = append(codes, SchedulingReasonNotSchedulable)
	}
	if account.AutoPauseOnExpired && account.ExpiresAt != nil && !now.Before(*account.ExpiresAt) {
		codes = append(codes, SchedulingReasonNotSchedulable)
	}
	if account.SupportsAccountQuota() && account.IsQuotaExceeded() {
		codes = append(codes, SchedulingReasonNotSchedulable)
	}
	if account.RateLimitResetAt != nil && now.Before(*account.RateLimitResetAt) {
		codes = append(codes, SchedulingReasonRateLimited)
	}
	if account.OverloadUntil != nil && now.Before(*account.OverloadUntil) {
		codes = append(codes, SchedulingReasonOverloaded)
	}
	if account.TempUnschedulableUntil != nil && now.Before(*account.TempUnschedulableUntil) {
		codes = append(codes, SchedulingReasonTempUnschedulable)
	}
	return NormalizeSchedulingReasons(codes)
}
