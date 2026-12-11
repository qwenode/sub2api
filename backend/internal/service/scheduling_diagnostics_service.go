package service

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

const defaultSchedulingDiagnosticsWindow = 15 * time.Minute

type SchedulingDiagnosticsService struct {
	cfg         *config.Config
	accountRepo AccountRepository
	groupRepo   GroupRepository
	snapshot    *SchedulerSnapshotService
	concurrency *ConcurrencyService
	ops         *OpsService
	gateway     *GatewayService
	openai      *OpenAIGatewayService
	store       SchedulingDiagnosticsStore
	instanceID  string
}

func NewSchedulingDiagnosticsService(
	cfg *config.Config,
	accountRepo AccountRepository,
	groupRepo GroupRepository,
	snapshot *SchedulerSnapshotService,
	concurrency *ConcurrencyService,
	ops *OpsService,
	gateway *GatewayService,
	openai *OpenAIGatewayService,
	store SchedulingDiagnosticsStore,
) *SchedulingDiagnosticsService {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "unknown"
	}
	return &SchedulingDiagnosticsService{
		cfg:         cfg,
		accountRepo: accountRepo,
		groupRepo:   groupRepo,
		snapshot:    snapshot,
		concurrency: concurrency,
		ops:         ops,
		gateway:     gateway,
		openai:      openai,
		store:       store,
		instanceID:  host,
	}
}

func (s *SchedulingDiagnosticsService) GetAccountDiagnostics(ctx context.Context, accountID int64, query SchedulingDiagnosticsQuery) (*SchedulingAccountDiagnostics, error) {
	if err := s.requireOps(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	result := &SchedulingAccountDiagnostics{
		SchedulingDiagnosticsMeta: s.newMeta(now),
		AccountID:                 accountID,
		GroupIDs:                  []int64{},
		Reasons:                   []SchedulingReason{},
	}
	if s.accountRepo == nil {
		s.markMissing(result, "account")
		return result, nil
	}
	account, err := s.accountRepo.GetByID(ctx, accountID)
	if err != nil {
		if errors.Is(err, ErrAccountNotFound) {
			return nil, err
		}
		s.markMissing(result, "account")
		return result, nil
	}
	if account == nil {
		return nil, ErrAccountNotFound
	}

	result.Name = account.Name
	result.Platform = account.Platform
	result.Type = account.Type
	result.GroupIDs = append([]int64{}, account.GroupIDs...)
	result.BlockedUntil = SchedulingAccountBlockWindows{
		RateLimitedUntil:       cloneTime(account.RateLimitResetAt),
		OverloadedUntil:        cloneTime(account.OverloadUntil),
		TempUnschedulableUntil: cloneTime(account.TempUnschedulableUntil),
	}

	platform := firstNonEmpty(query.Platform, account.Platform)
	groupID := query.GroupID
	if groupID == nil && len(account.GroupIDs) > 0 {
		id := account.GroupIDs[0]
		groupID = &id
	}

	requestCodes, coverage := s.diagnoseRequestReasons(ctx, account, platform, query.Model, groupID)
	result.Coverage.Sources = uniqueSortedStrings(append(result.Coverage.Sources, coverage...))
	result.Reasons = mergeSchedulingAccountReasons(account, now, requestCodes)
	result.Participation.CurrentlyEligible = len(result.Reasons) == 0

	s.fillAccountLoad(ctx, result, account)
	s.fillAccountSnapshot(ctx, result, account, platform, groupID)
	applySchedulingSnapshotEligibility(result)
	s.fillAccountSampling(ctx, result, accountID, query.Window)
	s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
	return result, nil
}

func (s *SchedulingDiagnosticsService) GetGroupDiagnostics(ctx context.Context, groupID int64, query SchedulingDiagnosticsQuery) (*SchedulingGroupDiagnostics, error) {
	if err := s.requireOps(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	result := &SchedulingGroupDiagnostics{
		SchedulingDiagnosticsMeta: s.newMeta(now),
		GroupID:                   groupID,
		ReasonCounts:              []SchedulingReason{},
		LayerDistribution:         []SchedulingNamedCount{},
		ReasonDistribution:        []SchedulingReason{},
	}
	if s.groupRepo == nil {
		s.markMissing(result, "group")
		return result, nil
	}
	group, err := s.groupRepo.GetByIDLite(ctx, groupID)
	if err != nil {
		if errors.Is(err, ErrGroupNotFound) {
			return nil, err
		}
		s.markMissing(result, "group")
		return result, nil
	}
	if group == nil {
		return nil, ErrGroupNotFound
	}

	platform := firstNonEmpty(query.Platform, group.Platform)
	gid := groupID
	if s.accountRepo == nil {
		s.markMissing(result, "account")
		s.fillGroupSnapshot(ctx, result, &gid, platform)
		s.fillGroupWindowStats(ctx, result, groupID, query.Window)
		s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
		return result, nil
	}
	accounts, err := s.accountRepo.ListByGroup(ctx, groupID)
	if err != nil {
		s.markMissing(result, "account")
	} else {
		if s.gateway != nil {
			ctx = s.gateway.withWindowCostPrefetch(ctx, accounts)
			ctx = s.gateway.withRPMPrefetch(ctx, accounts)
		}
		result.AccountTotal = len(accounts)
		reasonCounts := make(map[string]int64)
		loadReq := make([]AccountWithConcurrency, 0, len(accounts))
		for i := range accounts {
			account := &accounts[i]
			requestCodes, coverage := s.diagnoseRequestReasons(ctx, account, platform, query.Model, &gid)
			result.Coverage.Sources = uniqueSortedStrings(append(result.Coverage.Sources, coverage...))
			reasons := mergeSchedulingAccountReasons(account, now, requestCodes)
			if len(reasons) == 0 {
				result.CurrentlyEligible++
			}
			for _, reason := range reasons {
				reasonCounts[reason.Code]++
			}
			loadReq = append(loadReq, AccountWithConcurrency{ID: account.ID, MaxConcurrency: account.EffectiveLoadFactor()})
		}
		result.ReasonCounts = sortedSchedulingReasonCounts(reasonCounts)
		s.fillGroupCapacity(ctx, result, loadReq)
	}

	s.fillGroupSnapshot(ctx, result, &gid, platform)
	s.fillGroupWindowStats(ctx, result, groupID, query.Window)
	s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
	return result, nil
}

func (s *SchedulingDiagnosticsService) GetMetrics(ctx context.Context, query SchedulingDiagnosticsQuery) (*SchedulingMetricsDiagnostics, error) {
	if err := s.requireOps(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	result := &SchedulingMetricsDiagnostics{
		SchedulingDiagnosticsMeta: s.newMeta(now),
		Window:                    formatSchedulingWindow(query.Window),
		Platform:                  query.Platform,
		GroupID:                   query.GroupID,
		ReasonCounts:              []SchedulingReason{},
		MetricScope:               "instance_cumulative",
	}

	if s.openai != nil {
		if query.Platform == "" && query.GroupID == nil {
			result.OpenAI = schedulingOpenAIMetricsFromSnapshot(s.openai.SnapshotOpenAIAccountSchedulerMetrics())
			result.OpenAI.Scope = "instance_global"
			result.Coverage.Sources = append(result.Coverage.Sources, "openai_scheduler")
			result.Coverage.Platforms = append(result.Coverage.Platforms, PlatformOpenAI)
		} else {
			s.markMissing(result, "openai_metrics_scope")
		}
	} else {
		s.markMissing(result, "openai_scheduler")
	}

	shared := snapshotSchedulingSharedCounters()
	requests := snapshotSchedulingSharedRequests()
	memoryReasons := snapshotSchedulingSharedReasonCounts()
	if s.store != nil {
		stats, err := s.store.GetMetricsWindow(ctx, query.Platform, query.GroupID, windowStart(now, query.Window))
		if err != nil {
			s.markMissing(result, "redis_metrics")
			result.Shared = shared
			result.Requests = requests
			result.ReasonCounts = sortedSchedulingReasonCounts(memoryReasons)
			result.Coverage.Sources = append(result.Coverage.Sources, "memory")
		} else {
			result.MetricScope = "window_async"
			result.Shared = SchedulingSharedCounters{
				SelectTotal:    stats.SelectTotal,
				StickyHitTotal: stats.StickyHitTotal,
				WaitTotal:      stats.WaitTotal,
				FailureTotal:   stats.FailureTotal,
			}
			result.Requests = SchedulingRequestCounters{
				SuccessTotal: stats.SuccessTotal,
				FailureTotal: stats.FailureTotal,
				WaitTotal:    stats.WaitTotal,
			}
			result.ReasonCounts = sortedSchedulingReasonCounts(stats.ReasonCounts)
			result.Coverage.Sources = append(result.Coverage.Sources, "redis_metrics")
			if !stats.CollectedAt.IsZero() {
				result.FreshnessMS = now.Sub(stats.CollectedAt).Milliseconds()
			}
		}
		result.Queue = s.store.QueueStatus()
	} else {
		s.markMissing(result, "redis_metrics")
		result.Shared = shared
		result.Requests = requests
		result.ReasonCounts = sortedSchedulingReasonCounts(memoryReasons)
		result.Coverage.Sources = append(result.Coverage.Sources, "memory")
	}

	if s.snapshot != nil {
		outbox := s.snapshot.DiagnoseOutbox(ctx)
		result.Snapshot = outbox
		platform := query.Platform
		if platform == "" && query.GroupID != nil && s.groupRepo != nil {
			if group, err := s.groupRepo.GetByIDLite(ctx, *query.GroupID); err == nil && group != nil {
				platform = group.Platform
			}
		}
		if platform != "" {
			health, err := s.snapshot.InspectSnapshot(ctx, query.GroupID, platform)
			if err != nil {
				s.markMissing(result, "snapshot")
			} else {
				result.Snapshot.Ready = health.Ready
				result.Snapshot.Active = health.Active
				result.Snapshot.Revision = health.Revision
				result.Coverage.Sources = append(result.Coverage.Sources, "snapshot")
			}
		} else {
			result.Coverage.Sources = append(result.Coverage.Sources, "outbox")
		}
	} else {
		s.markMissing(result, "snapshot")
	}

	if s.concurrency != nil && query.GroupID != nil && s.accountRepo != nil {
		accounts, err := s.accountRepo.ListByGroup(ctx, *query.GroupID)
		if err != nil {
			s.markMissing(result, "concurrency")
		} else {
			result.Waiting = sumAccountWaiting(s.loadMap(ctx, accounts))
			result.Coverage.Sources = append(result.Coverage.Sources, "concurrency")
		}
	}

	result.Coverage.Sources = uniqueSortedStrings(result.Coverage.Sources)
	result.Coverage.Platforms = uniqueSortedStrings(result.Coverage.Platforms)
	s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
	return result, nil
}

func (s *SchedulingDiagnosticsService) GetRequestTrace(ctx context.Context, requestID string) (*SchedulingRequestTrace, error) {
	if err := s.requireOps(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	result := &SchedulingRequestTrace{
		SchedulingDiagnosticsMeta: s.newMeta(now),
		RequestID:                 requestID,
		Status:                    SchedulingTraceStatusNotSampled,
	}
	if s.store == nil {
		s.markMissing(result, "redis_traces")
		s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
		return result, nil
	}
	trace, status, err := s.store.GetTrace(ctx, requestID)
	if err != nil {
		s.markMissing(result, "redis_traces")
		s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
		return result, nil
	}
	if trace != nil {
		result = trace
		result.SchedulingDiagnosticsMeta = s.mergeMeta(result.SchedulingDiagnosticsMeta, now)
		result.Coverage.Sources = uniqueSortedStrings(append(result.Coverage.Sources, "redis_traces"))
	}
	if status != "" {
		result.Status = status
	}
	s.finishMeta(&result.SchedulingDiagnosticsMeta, now)
	return result, nil
}

func (s *SchedulingDiagnosticsService) requireOps(ctx context.Context) error {
	if s == nil || s.ops == nil {
		return nil
	}
	return s.ops.RequireMonitoringEnabled(ctx)
}

func (s *SchedulingDiagnosticsService) diagnosticsConfig() config.GatewaySchedulingDiagnosticsConfig {
	if s == nil || s.cfg == nil {
		return config.GatewaySchedulingDiagnosticsConfig{}
	}
	return s.cfg.Gateway.Scheduling.Diagnostics
}

func (s *SchedulingDiagnosticsService) newMeta(now time.Time) SchedulingDiagnosticsMeta {
	cfg := s.diagnosticsConfig()
	return SchedulingDiagnosticsMeta{
		CollectedAt: now,
		Source:      SchedulingDiagnosticsSourceMixed,
		InstanceID:  s.instanceID,
		Sampling: SchedulingDiagnosticsSampling{
			Enabled:            cfg.Enabled,
			SampleRate:         cfg.SampleRate,
			AlwaysSampleErrors: cfg.AlwaysSampleErrors,
		},
	}
}

func (s *SchedulingDiagnosticsService) mergeMeta(existing SchedulingDiagnosticsMeta, now time.Time) SchedulingDiagnosticsMeta {
	base := s.newMeta(now)
	if existing.Source != "" {
		base.Source = existing.Source
	}
	base.Coverage.Sources = uniqueSortedStrings(append(base.Coverage.Sources, existing.Coverage.Sources...))
	base.Coverage.Platforms = uniqueSortedStrings(append(base.Coverage.Platforms, existing.Coverage.Platforms...))
	base.Coverage.Layers = uniqueSortedStrings(append(base.Coverage.Layers, existing.Coverage.Layers...))
	base.Missing = uniqueSortedStrings(append(base.Missing, existing.Missing...))
	base.Sampling.DroppedCount = existing.Sampling.DroppedCount
	base.Sampling.TraceCount = existing.Sampling.TraceCount
	return base
}

func (s *SchedulingDiagnosticsService) markMissing(host any, source string) {
	switch typed := host.(type) {
	case *SchedulingAccountDiagnostics:
		typed.Missing = uniqueSortedStrings(append(typed.Missing, source))
		typed.Partial = true
	case *SchedulingGroupDiagnostics:
		typed.Missing = uniqueSortedStrings(append(typed.Missing, source))
		typed.Partial = true
	case *SchedulingMetricsDiagnostics:
		typed.Missing = uniqueSortedStrings(append(typed.Missing, source))
		typed.Partial = true
	case *SchedulingRequestTrace:
		typed.Missing = uniqueSortedStrings(append(typed.Missing, source))
		typed.Partial = true
	}
}

func (s *SchedulingDiagnosticsService) finishMeta(meta *SchedulingDiagnosticsMeta, now time.Time) {
	if meta == nil {
		return
	}
	meta.CollectedAt = now
	meta.Coverage.Sources = uniqueSortedStrings(meta.Coverage.Sources)
	meta.Coverage.Platforms = uniqueSortedStrings(meta.Coverage.Platforms)
	meta.Coverage.Layers = uniqueSortedStrings(meta.Coverage.Layers)
	meta.Missing = uniqueSortedStrings(meta.Missing)
	if len(meta.Missing) > 0 {
		meta.Partial = true
	}
	if meta.Source == "" {
		meta.Source = SchedulingDiagnosticsSourceMixed
	}
}

func (s *SchedulingDiagnosticsService) diagnoseRequestReasons(ctx context.Context, account *Account, platform, model string, groupID *int64) ([]string, []string) {
	var coverage []string
	if accountUsesOpenAIGateway(account, platform) {
		if s.openai == nil {
			return nil, []string{"openai_scheduler"}
		}
		coverage = append(coverage, "openai_scheduler")
		req := OpenAIAccountScheduleRequest{
			GroupID:        groupID,
			Platform:       platform,
			RequestedModel: model,
		}
		return s.openai.DiagnoseAccountRequestReasons(ctx, account, req), coverage
	}
	if s.gateway == nil {
		return nil, []string{"shared_gateway"}
	}
	coverage = append(coverage, "shared_gateway")
	return s.gateway.DiagnoseAccountRequestReasons(ctx, account, platform, model, groupID), coverage
}

func (s *SchedulingDiagnosticsService) fillAccountLoad(ctx context.Context, result *SchedulingAccountDiagnostics, account *Account) {
	if s.concurrency == nil {
		s.markMissing(result, "concurrency")
		return
	}
	loads, err := s.concurrency.GetAccountsLoadBatch(ctx, []AccountWithConcurrency{{
		ID:             account.ID,
		MaxConcurrency: account.EffectiveLoadFactor(),
	}})
	if err != nil {
		s.markMissing(result, "concurrency")
		return
	}
	result.Coverage.Sources = append(result.Coverage.Sources, "concurrency")
	if info := loads[account.ID]; info != nil {
		result.Load = SchedulingAccountLoad{
			CurrentInUse:   int64(info.CurrentConcurrency),
			MaxCapacity:    int64(account.EffectiveLoadFactor()),
			WaitingInQueue: int64(info.WaitingCount),
		}
		if s.waitQueueFull(info.WaitingCount) {
			result.Reasons = NormalizeSchedulingReasons(append(reasonCodes(result.Reasons), SchedulingReasonWaitQueueFull))
			result.Participation.CurrentlyEligible = len(result.Reasons) == 0
		}
	} else {
		result.Load.MaxCapacity = int64(account.EffectiveLoadFactor())
	}
}

func (s *SchedulingDiagnosticsService) fillAccountSnapshot(ctx context.Context, result *SchedulingAccountDiagnostics, account *Account, platform string, groupID *int64) {
	if s.snapshot == nil {
		s.markMissing(result, "snapshot")
		return
	}
	health, err := s.snapshot.InspectSnapshot(ctx, groupID, platform)
	if err != nil {
		s.markMissing(result, "snapshot")
		return
	}
	result.Snapshot.Ready = health.Ready
	result.Snapshot.Active = health.Active
	result.Snapshot.Revision = health.Revision
	if groupID != nil {
		result.Snapshot.Bucket = s.snapshot.bucketFor(groupID, platform, s.snapshot.resolveMode(platform, false)).String()
	}
	inSnapshot, err := s.snapshot.SnapshotContainsAccount(ctx, groupID, platform, account.ID)
	if err != nil {
		s.markMissing(result, "snapshot")
		return
	}
	result.Snapshot.InSnapshot = inSnapshot
	result.Coverage.Sources = append(result.Coverage.Sources, "snapshot")
}

func (s *SchedulingDiagnosticsService) fillAccountSampling(ctx context.Context, result *SchedulingAccountDiagnostics, accountID int64, window time.Duration) {
	if s.store == nil {
		s.markMissing(result, "redis_metrics")
		return
	}
	count, err := s.store.GetAccountSampledSelectCount(ctx, accountID, windowStart(time.Now().UTC(), window))
	if err != nil {
		s.markMissing(result, "redis_metrics")
		return
	}
	result.SampledSelectCount = count
	result.Participation.SampledRecentlySelected = count > 0
	result.Coverage.Sources = append(result.Coverage.Sources, "redis_metrics")
}

func (s *SchedulingDiagnosticsService) fillGroupCapacity(ctx context.Context, result *SchedulingGroupDiagnostics, loadReq []AccountWithConcurrency) {
	if s.concurrency == nil {
		s.markMissing(result, "concurrency")
		return
	}
	loads, err := s.concurrency.GetAccountsLoadBatch(ctx, loadReq)
	if err != nil {
		s.markMissing(result, "concurrency")
		return
	}
	result.Coverage.Sources = append(result.Coverage.Sources, "concurrency")
	for _, item := range loadReq {
		result.Capacity.MaxCapacity += int64(item.MaxConcurrency)
		if info := loads[item.ID]; info != nil {
			result.Capacity.CurrentInUse += int64(info.CurrentConcurrency)
			result.Capacity.WaitingInQueue += int64(info.WaitingCount)
		}
	}
}

func (s *SchedulingDiagnosticsService) fillGroupSnapshot(ctx context.Context, result *SchedulingGroupDiagnostics, groupID *int64, platform string) {
	if s.snapshot == nil {
		s.markMissing(result, "snapshot")
		return
	}
	outbox := s.snapshot.DiagnoseOutbox(ctx)
	result.Snapshot.OutboxHealthy = outbox.OutboxHealthy
	result.Snapshot.OutboxLagSeconds = outbox.OutboxLagSeconds
	result.Snapshot.RebuildHealthy = outbox.RebuildHealthy
	health, err := s.snapshot.InspectSnapshot(ctx, groupID, platform)
	if err != nil {
		s.markMissing(result, "snapshot")
		return
	}
	result.Snapshot.Ready = health.Ready
	result.Snapshot.Active = health.Active
	result.Snapshot.Revision = health.Revision
	result.Coverage.Sources = append(result.Coverage.Sources, "snapshot", "outbox")
}

func (s *SchedulingDiagnosticsService) fillGroupWindowStats(ctx context.Context, result *SchedulingGroupDiagnostics, groupID int64, window time.Duration) {
	if s.store == nil {
		s.markMissing(result, "redis_metrics")
		result.LayerDistribution = sortedSchedulingNamedCounts(snapshotSchedulingSharedLayerCounts())
		result.ReasonDistribution = sortedSchedulingReasonCounts(snapshotSchedulingSharedReasonCounts())
		result.Coverage.Sources = append(result.Coverage.Sources, "memory")
		return
	}
	stats, err := s.store.GetGroupWindowStats(ctx, groupID, windowStart(time.Now().UTC(), window))
	if err != nil {
		s.markMissing(result, "redis_metrics")
		return
	}
	result.LayerDistribution = sortedSchedulingNamedCounts(stats.LayerCounts)
	result.ReasonDistribution = sortedSchedulingReasonCounts(stats.ReasonCounts)
	result.Coverage.Sources = append(result.Coverage.Sources, "redis_metrics")
}

func (s *SchedulingDiagnosticsService) loadMap(ctx context.Context, accounts []Account) map[int64]*AccountLoadInfo {
	if s.concurrency == nil || len(accounts) == 0 {
		return nil
	}
	req := make([]AccountWithConcurrency, 0, len(accounts))
	for i := range accounts {
		req = append(req, AccountWithConcurrency{ID: accounts[i].ID, MaxConcurrency: accounts[i].EffectiveLoadFactor()})
	}
	loads, err := s.concurrency.GetAccountsLoadBatch(ctx, req)
	if err != nil {
		return nil
	}
	return loads
}

func (s *SchedulingDiagnosticsService) waitQueueFull(waiting int) bool {
	if s == nil || s.cfg == nil {
		return false
	}
	return waiting >= s.cfg.Gateway.Scheduling.FallbackMaxWaiting && s.cfg.Gateway.Scheduling.FallbackMaxWaiting > 0
}

func sumAccountWaiting(loads map[int64]*AccountLoadInfo) int64 {
	var total int64
	for _, info := range loads {
		if info != nil {
			total += int64(info.WaitingCount)
		}
	}
	return total
}

func windowStart(now time.Time, window time.Duration) time.Time {
	if window <= 0 {
		window = defaultSchedulingDiagnosticsWindow
	}
	return now.Add(-window)
}

func formatSchedulingWindow(window time.Duration) string {
	if window <= 0 {
		window = defaultSchedulingDiagnosticsWindow
	}
	return window.String()
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func reasonCodes(reasons []SchedulingReason) []string {
	codes := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		codes = append(codes, reason.Code)
	}
	return codes
}
