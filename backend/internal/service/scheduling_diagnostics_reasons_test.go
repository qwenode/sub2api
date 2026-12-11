package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNormalizeSchedulingReasonCodeAliasesAndPrefixes(t *testing.T) {
	require.Equal(t, "", NormalizeSchedulingReasonCode(" "))
	require.Equal(t, SchedulingReasonNotSchedulable, NormalizeSchedulingReasonCode("unschedulable"))
	require.Equal(t, SchedulingReasonPlatformMismatch, NormalizeSchedulingReasonCode("platform_filtered"))
	require.Equal(t, SchedulingReasonModelNotSupported, NormalizeSchedulingReasonCode("model_unsupported"))
	require.Equal(t, SchedulingReasonProfitControlVeto, NormalizeSchedulingReasonCode("profit_threshold"))
	require.Equal(t, SchedulingReasonCapabilityMismatch, NormalizeSchedulingReasonCode("compact_unsupported"))
	require.Equal(t, "quota_auto_pause_daily", NormalizeSchedulingReasonCode("quota_auto_pause_daily"))
	require.Equal(t, "grok_custom_gate", NormalizeSchedulingReasonCode("grok_custom_gate"))
	require.Equal(t, SchedulingReasonRateLimited, NormalizeSchedulingReasonCode(SchedulingReasonRateLimited))
}

func TestKnownSchedulingReasonCodesCoverCatalog(t *testing.T) {
	got := map[string]struct{}{}
	for _, code := range KnownSchedulingReasonCodes() {
		got[code] = struct{}{}
	}
	for _, code := range []string{
		SchedulingReasonNotSchedulable,
		SchedulingReasonRateLimited,
		SchedulingReasonOverloaded,
		SchedulingReasonTempUnschedulable,
		SchedulingReasonPlatformMismatch,
		SchedulingReasonModelNotSupported,
		SchedulingReasonModelScopeMismatch,
		SchedulingReasonChannelUpstreamRestricted,
		SchedulingReasonWindowCostBlocked,
		SchedulingReasonRPMBlocked,
		SchedulingReasonPrivacyNotSet,
		SchedulingReasonRuntimeBlocked,
		SchedulingReasonProxyStreamQuarantined,
		SchedulingReasonQuotaAutoPause,
		SchedulingReasonShadowParentUnhealthy,
		SchedulingReasonCapabilityMismatch,
		SchedulingReasonTransportIncompatible,
		SchedulingReasonSessionLimit,
		SchedulingReasonWaitQueueFull,
		SchedulingReasonProfitControlVeto,
		SchedulingReasonGrokFreeQuotaSoftGate,
		SchedulingReasonGrokTeamModelRateLimit,
		SchedulingReasonGrokModelQuotaBlock,
	} {
		_, ok := got[code]
		require.True(t, ok, code)
	}
}

func TestNormalizeSchedulingReasonsSortsAndDedups(t *testing.T) {
	got := NormalizeSchedulingReasons([]string{
		"model_unsupported",
		SchedulingReasonRateLimited,
		"unschedulable",
		SchedulingReasonRateLimited,
		"",
	})
	require.Equal(t, []string{
		SchedulingReasonModelNotSupported,
		SchedulingReasonNotSchedulable,
		SchedulingReasonRateLimited,
	}, reasonCodes(got))
	require.Equal(t, "Account is in a rate-limit cooldown", got[2].Message)
	require.Equal(t, "Account is auto-paused by quota", SchedulingReasonMessage("quota_auto_pause_weekly"))
	require.Equal(t, "Grok scheduling gate filtered the pool", SchedulingReasonMessage("grok_other"))
}

func TestClassifyAccountStatusReasons(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	until := now.Add(time.Hour)
	expired := now.Add(-time.Minute)

	require.Equal(t, []string{SchedulingReasonNotSchedulable}, reasonCodes(ClassifyAccountStatusReasons(nil, now)))

	active := &Account{Status: StatusActive, Schedulable: true}
	require.Empty(t, ClassifyAccountStatusReasons(active, now))

	limited := &Account{Status: StatusActive, Schedulable: true, RateLimitResetAt: &until, OverloadUntil: &until, TempUnschedulableUntil: &until}
	require.Equal(t, []string{
		SchedulingReasonOverloaded,
		SchedulingReasonRateLimited,
		SchedulingReasonTempUnschedulable,
	}, reasonCodes(ClassifyAccountStatusReasons(limited, now)))

	inactive := &Account{Status: "disabled", Schedulable: false, RateLimitResetAt: &expired}
	require.Equal(t, []string{SchedulingReasonNotSchedulable}, reasonCodes(ClassifyAccountStatusReasons(inactive, now)))
}
