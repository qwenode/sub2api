package service

import (
	"sort"
	"strings"
	"time"
)

const (
	SchedulingDiagnosticsSourceRedis    = "redis"
	SchedulingDiagnosticsSourceSnapshot = "snapshot"
	SchedulingDiagnosticsSourceDatabase = "database"
	SchedulingDiagnosticsSourceMemory   = "memory"
	SchedulingDiagnosticsSourceMixed    = "mixed"

	SchedulingParticipationCurrentlyEligible       = "currently_eligible"
	SchedulingParticipationSampledRecentlySelected = "sampled_recently_selected"

	SchedulingTraceStatusSampled    = "sampled"
	SchedulingTraceStatusNotSampled = "not_sampled"
	SchedulingTraceStatusExpired    = "expired"
	SchedulingTraceStatusEvicted    = "evicted"
)

type SchedulingDiagnosticsMeta struct {
	CollectedAt time.Time                     `json:"collected_at"`
	Source      string                        `json:"source"`
	Partial     bool                          `json:"partial"`
	FreshnessMS int64                         `json:"freshness_ms"`
	Coverage    SchedulingDiagnosticsCoverage `json:"coverage"`
	Sampling    SchedulingDiagnosticsSampling `json:"sampling"`
	Missing     []string                      `json:"missing,omitempty"`
	InstanceID  string                        `json:"instance_id,omitempty"`
}

type SchedulingDiagnosticsCoverage struct {
	Platforms []string `json:"platforms,omitempty"`
	Layers    []string `json:"layers,omitempty"`
	Sources   []string `json:"sources,omitempty"`
}

type SchedulingDiagnosticsSampling struct {
	Enabled            bool    `json:"enabled"`
	SampleRate         float64 `json:"sample_rate"`
	AlwaysSampleErrors bool    `json:"always_sample_errors"`
	DroppedCount       int64   `json:"dropped_count"`
	TraceCount         int64   `json:"trace_count,omitempty"`
}

type SchedulingReason struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Count   int64  `json:"count,omitempty"`
}

type SchedulingNamedCount struct {
	Name  string `json:"name"`
	Count int64  `json:"count"`
}

type SchedulingAccountParticipation struct {
	CurrentlyEligible       bool `json:"currently_eligible"`
	SampledRecentlySelected bool `json:"sampled_recently_selected"`
}

type SchedulingSnapshotMembership struct {
	InSnapshot bool   `json:"in_snapshot"`
	Bucket     string `json:"bucket,omitempty"`
	Ready      bool   `json:"ready"`
	Active     bool   `json:"active"`
	Revision   string `json:"revision,omitempty"`
}

type SchedulingSnapshotHealth struct {
	Ready            bool   `json:"ready"`
	Active           bool   `json:"active"`
	Revision         string `json:"revision,omitempty"`
	OutboxHealthy    bool   `json:"outbox_healthy"`
	OutboxLagSeconds int64  `json:"outbox_lag_seconds,omitempty"`
	RebuildHealthy   bool   `json:"rebuild_healthy"`
}

type SchedulingAccountLoad struct {
	CurrentInUse   int64 `json:"current_in_use"`
	MaxCapacity    int64 `json:"max_capacity"`
	WaitingInQueue int64 `json:"waiting_in_queue"`
}

type SchedulingAccountBlockWindows struct {
	RateLimitedUntil       *time.Time `json:"rate_limited_until,omitempty"`
	OverloadedUntil        *time.Time `json:"overloaded_until,omitempty"`
	TempUnschedulableUntil *time.Time `json:"temp_unschedulable_until,omitempty"`
}

type SchedulingAccountDiagnostics struct {
	SchedulingDiagnosticsMeta
	AccountID          int64                          `json:"account_id"`
	Name               string                         `json:"name"`
	Platform           string                         `json:"platform"`
	Type               string                         `json:"type,omitempty"`
	GroupIDs           []int64                        `json:"group_ids"`
	Participation      SchedulingAccountParticipation `json:"participation"`
	Snapshot           SchedulingSnapshotMembership   `json:"snapshot"`
	Load               SchedulingAccountLoad          `json:"load"`
	BlockedUntil       SchedulingAccountBlockWindows  `json:"blocked_until"`
	Reasons            []SchedulingReason             `json:"reasons"`
	SampledSelectCount int64                          `json:"sampled_select_count"`
}

type SchedulingGroupDiagnostics struct {
	SchedulingDiagnosticsMeta
	GroupID            int64                    `json:"group_id"`
	AccountTotal       int                      `json:"account_total"`
	CurrentlyEligible  int                      `json:"currently_eligible"`
	ReasonCounts       []SchedulingReason       `json:"reason_counts"`
	Capacity           SchedulingAccountLoad    `json:"capacity"`
	Snapshot           SchedulingSnapshotHealth `json:"snapshot"`
	LayerDistribution  []SchedulingNamedCount   `json:"layer_distribution"`
	ReasonDistribution []SchedulingReason       `json:"reason_distribution"`
}

type SchedulingOpenAIMetrics struct {
	Scope                    string  `json:"scope"`
	SelectTotal              int64   `json:"select_total"`
	StickyPreviousHitTotal   int64   `json:"sticky_previous_hit_total"`
	StickySessionHitTotal    int64   `json:"sticky_session_hit_total"`
	LoadBalanceSelectTotal   int64   `json:"load_balance_select_total"`
	AccountSwitchTotal       int64   `json:"account_switch_total"`
	SchedulerLatencyMsTotal  int64   `json:"scheduler_latency_ms_total"`
	SchedulerLatencyMsAvg    float64 `json:"scheduler_latency_ms_avg"`
	StickyHitRatio           float64 `json:"sticky_hit_ratio"`
	AccountSwitchRate        float64 `json:"account_switch_rate"`
	LoadSkewAvg              float64 `json:"load_skew_avg"`
	RuntimeStatsAccountCount int     `json:"runtime_stats_account_count"`
}

type SchedulingSharedCounters struct {
	SelectTotal    int64 `json:"select_total"`
	StickyHitTotal int64 `json:"sticky_hit_total"`
	WaitTotal      int64 `json:"wait_total"`
	FailureTotal   int64 `json:"failure_total"`
}

type SchedulingRequestCounters struct {
	SuccessTotal int64 `json:"success_total"`
	FailureTotal int64 `json:"failure_total"`
	WaitTotal    int64 `json:"wait_total"`
}

type SchedulingCollectorQueueStatus struct {
	DroppedCount    int64      `json:"dropped_count"`
	EncodeFailCount int64      `json:"encode_fail_count"`
	ExpiredCount    int64      `json:"expired_count"`
	EvictedCount    int64      `json:"evicted_count"`
	LastFlushAt     *time.Time `json:"last_flush_at,omitempty"`
}

type SchedulingMetricsDiagnostics struct {
	SchedulingDiagnosticsMeta
	Window       string                         `json:"window"`
	Platform     string                         `json:"platform,omitempty"`
	GroupID      *int64                         `json:"group_id,omitempty"`
	OpenAI       SchedulingOpenAIMetrics        `json:"openai"`
	Shared       SchedulingSharedCounters       `json:"shared"`
	Requests     SchedulingRequestCounters      `json:"requests"`
	Waiting      int64                          `json:"waiting"`
	Snapshot     SchedulingSnapshotHealth       `json:"snapshot"`
	Queue        SchedulingCollectorQueueStatus `json:"queue"`
	ReasonCounts []SchedulingReason             `json:"reason_counts"`
	MetricScope  string                         `json:"metric_scope"`
}

type SchedulingWaitPlan struct {
	Kind       string `json:"kind,omitempty"`
	AccountID  int64  `json:"account_id,omitempty"`
	Waiting    int    `json:"waiting,omitempty"`
	MaxWaiting int    `json:"max_waiting,omitempty"`
	TimeoutMS  int64  `json:"timeout_ms,omitempty"`
}

type SchedulingTraceCandidate struct {
	AccountID int64                  `json:"account_id"`
	Stage     string                 `json:"stage"`
	Reason    *SchedulingReason      `json:"reason,omitempty"`
	Load      *SchedulingAccountLoad `json:"load,omitempty"`
	Attempts  int                    `json:"attempts,omitempty"`
}

type SchedulingRequestTrace struct {
	SchedulingDiagnosticsMeta
	RequestID           string                     `json:"request_id"`
	ClientRequestID     string                     `json:"client_request_id,omitempty"`
	Status              string                     `json:"status"`
	Platform            string                     `json:"platform,omitempty"`
	GroupID             *int64                     `json:"group_id,omitempty"`
	Layer               string                     `json:"layer,omitempty"`
	StickyPreviousHit   bool                       `json:"sticky_previous_hit"`
	StickySessionHit    bool                       `json:"sticky_session_hit"`
	CandidateCount      int                        `json:"candidate_count"`
	TopK                int                        `json:"top_k,omitempty"`
	LatencyMs           int64                      `json:"latency_ms,omitempty"`
	LoadSkew            float64                    `json:"load_skew,omitempty"`
	SelectedAccountID   int64                      `json:"selected_account_id,omitempty"`
	SelectedAccountType string                     `json:"selected_account_type,omitempty"`
	WaitPlan            *SchedulingWaitPlan        `json:"wait_plan,omitempty"`
	Candidates          []SchedulingTraceCandidate `json:"candidates,omitempty"`
	Failed              bool                       `json:"failed"`
}

type SchedulingDiagnosticsQuery struct {
	Platform string
	GroupID  *int64
	Model    string
	Window   time.Duration
}

func schedulingOpenAIMetricsFromSnapshot(snapshot OpenAIAccountSchedulerMetricsSnapshot) SchedulingOpenAIMetrics {
	return SchedulingOpenAIMetrics{
		SelectTotal:              snapshot.SelectTotal,
		StickyPreviousHitTotal:   snapshot.StickyPreviousHitTotal,
		StickySessionHitTotal:    snapshot.StickySessionHitTotal,
		LoadBalanceSelectTotal:   snapshot.LoadBalanceSelectTotal,
		AccountSwitchTotal:       snapshot.AccountSwitchTotal,
		SchedulerLatencyMsTotal:  snapshot.SchedulerLatencyMsTotal,
		SchedulerLatencyMsAvg:    snapshot.SchedulerLatencyMsAvg,
		StickyHitRatio:           snapshot.StickyHitRatio,
		AccountSwitchRate:        snapshot.AccountSwitchRate,
		LoadSkewAvg:              snapshot.LoadSkewAvg,
		RuntimeStatsAccountCount: snapshot.RuntimeStatsAccountCount,
	}
}

func applyOpenAIScheduleDecision(trace *SchedulingRequestTrace, decision OpenAIAccountScheduleDecision) {
	if trace == nil {
		return
	}
	trace.Layer = decision.Layer
	trace.StickyPreviousHit = decision.StickyPreviousHit
	trace.StickySessionHit = decision.StickySessionHit
	trace.CandidateCount = decision.CandidateCount
	trace.TopK = decision.TopK
	trace.LatencyMs = decision.LatencyMs
	trace.LoadSkew = decision.LoadSkew
	trace.SelectedAccountID = decision.SelectedAccountID
	trace.SelectedAccountType = decision.SelectedAccountType
}

func sortedSchedulingNamedCounts(counts map[string]int64) []SchedulingNamedCount {
	if len(counts) == 0 {
		return []SchedulingNamedCount{}
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]SchedulingNamedCount, 0, len(names))
	for _, name := range names {
		out = append(out, SchedulingNamedCount{Name: name, Count: counts[name]})
	}
	return out
}

func sortedSchedulingReasonCounts(counts map[string]int64) []SchedulingReason {
	if len(counts) == 0 {
		return []SchedulingReason{}
	}
	codes := make([]string, 0, len(counts))
	for code := range counts {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	out := make([]SchedulingReason, 0, len(codes))
	for _, code := range codes {
		reason := NewSchedulingReason(code)
		reason.Count = counts[code]
		out = append(out, reason)
	}
	return out
}

func uniqueSortedStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
