package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type diagTestAccountRepo struct {
	AccountRepository
	accounts map[int64]*Account
	byGroup  map[int64][]Account
	getErr   error
	listErr  error
}

func (r *diagTestAccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	account, ok := r.accounts[id]
	if !ok {
		return nil, ErrAccountNotFound
	}
	copy := *account
	return &copy, nil
}

func (r *diagTestAccountRepo) ListByGroup(_ context.Context, groupID int64) ([]Account, error) {
	if r.listErr != nil {
		return nil, r.listErr
	}
	return append([]Account(nil), r.byGroup[groupID]...), nil
}

type diagTestGroupRepo struct {
	GroupRepository
	groups map[int64]*Group
	getErr error
}

func (r *diagTestGroupRepo) GetByIDLite(_ context.Context, id int64) (*Group, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	group, ok := r.groups[id]
	if !ok {
		return nil, ErrGroupNotFound
	}
	copy := *group
	return &copy, nil
}

type diagTestStore struct {
	selectCount int64
	selectErr   error
	groupStats  SchedulingWindowStats
	groupErr    error
	metrics     SchedulingWindowStats
	metricsErr  error
	trace       *SchedulingRequestTrace
	traceStatus string
	traceErr    error
	queue       SchedulingCollectorQueueStatus
}

func (s diagTestStore) GetAccountSampledSelectCount(context.Context, int64, time.Time) (int64, error) {
	return s.selectCount, s.selectErr
}

func (s diagTestStore) GetGroupWindowStats(context.Context, int64, time.Time) (SchedulingWindowStats, error) {
	return s.groupStats, s.groupErr
}

func (s diagTestStore) GetMetricsWindow(context.Context, string, *int64, time.Time) (SchedulingWindowStats, error) {
	return s.metrics, s.metricsErr
}

func (s diagTestStore) GetTrace(context.Context, string) (*SchedulingRequestTrace, string, error) {
	return s.trace, s.traceStatus, s.traceErr
}

func (s diagTestStore) QueueStatus() SchedulingCollectorQueueStatus {
	return s.queue
}

func testSchedulingDiagnosticsService(accountRepo AccountRepository, groupRepo GroupRepository, store SchedulingDiagnosticsStore) *SchedulingDiagnosticsService {
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.Diagnostics = config.GatewaySchedulingDiagnosticsConfig{
		Enabled:            true,
		SampleRate:         0.01,
		AlwaysSampleErrors: true,
	}
	return NewSchedulingDiagnosticsService(cfg, accountRepo, groupRepo, nil, nil, nil, nil, nil, store)
}

func TestGetAccountDiagnosticsEligibilityAndPartial(t *testing.T) {
	now := time.Now().UTC()
	until := now.Add(time.Hour)
	account := &Account{
		ID:               7,
		Name:             "acct",
		Platform:         PlatformAnthropic,
		Type:             AccountTypeAPIKey,
		Status:           StatusActive,
		Schedulable:      true,
		GroupIDs:         []int64{3},
		Credentials:      map[string]any{"api_key": "sk-secret"},
		RateLimitResetAt: &until,
	}
	store := diagTestStore{selectCount: 4, selectErr: errors.New("redis down")}
	svc := testSchedulingDiagnosticsService(&diagTestAccountRepo{accounts: map[int64]*Account{7: account}}, nil, store)

	result, err := svc.GetAccountDiagnostics(context.Background(), 7, SchedulingDiagnosticsQuery{Window: 15 * time.Minute})
	require.NoError(t, err)
	require.True(t, result.Partial)
	require.Contains(t, result.Missing, "redis_metrics")
	require.Contains(t, result.Coverage.Sources, "shared_gateway")
	require.False(t, result.Participation.CurrentlyEligible)
	require.False(t, result.Participation.SampledRecentlySelected)
	require.Equal(t, []string{SchedulingReasonRateLimited}, reasonCodes(result.Reasons))
	require.Equal(t, "acct", result.Name)
	require.NotContains(t, result.Name, "sk-secret")
	require.GreaterOrEqual(t, result.FreshnessMS, int64(0))
	require.Equal(t, 0.01, result.Sampling.SampleRate)
}

func TestGetAccountDiagnosticsCurrentlyEligible(t *testing.T) {
	account := &Account{
		ID:          8,
		Name:        "ok",
		Platform:    PlatformAnthropic,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    []int64{3},
	}
	svc := testSchedulingDiagnosticsService(
		&diagTestAccountRepo{accounts: map[int64]*Account{8: account}},
		nil,
		diagTestStore{selectCount: 2},
	)
	result, err := svc.GetAccountDiagnostics(context.Background(), 8, SchedulingDiagnosticsQuery{})
	require.NoError(t, err)
	require.True(t, result.Participation.CurrentlyEligible)
	require.True(t, result.Participation.SampledRecentlySelected)
	require.Equal(t, int64(2), result.SampledSelectCount)
	require.Empty(t, result.Reasons)
}

func TestGetAccountDiagnosticsNotFound(t *testing.T) {
	svc := testSchedulingDiagnosticsService(&diagTestAccountRepo{accounts: map[int64]*Account{}}, nil, diagTestStore{})
	_, err := svc.GetAccountDiagnostics(context.Background(), 99, SchedulingDiagnosticsQuery{})
	require.ErrorIs(t, err, ErrAccountNotFound)
}

func TestGetGroupDiagnosticsReasonCountsAndPartial(t *testing.T) {
	until := time.Now().UTC().Add(time.Hour)
	accounts := []Account{
		{ID: 1, Status: StatusActive, Schedulable: true, Platform: PlatformAnthropic, GroupIDs: []int64{4}},
		{ID: 2, Status: StatusActive, Schedulable: true, Platform: PlatformAnthropic, GroupIDs: []int64{4}, RateLimitResetAt: &until},
	}
	svc := testSchedulingDiagnosticsService(
		&diagTestAccountRepo{byGroup: map[int64][]Account{4: accounts}},
		&diagTestGroupRepo{groups: map[int64]*Group{4: {ID: 4, Platform: PlatformAnthropic}}},
		diagTestStore{groupErr: errors.New("redis down")},
	)
	result, err := svc.GetGroupDiagnostics(context.Background(), 4, SchedulingDiagnosticsQuery{})
	require.NoError(t, err)
	require.Equal(t, 2, result.AccountTotal)
	require.Equal(t, 1, result.CurrentlyEligible)
	require.Equal(t, int64(1), result.ReasonCounts[0].Count)
	require.Equal(t, SchedulingReasonRateLimited, result.ReasonCounts[0].Code)
	require.True(t, result.Partial)
	require.Contains(t, result.Missing, "redis_metrics")
}

func TestGetMetricsPartialCoverageAndFreshness(t *testing.T) {
	collected := time.Now().UTC().Add(-3 * time.Second)
	store := diagTestStore{
		metrics: SchedulingWindowStats{
			SelectTotal:  9,
			SuccessTotal: 7,
			FailureTotal: 2,
			ReasonCounts: map[string]int64{SchedulingReasonRateLimited: 3},
			CollectedAt:  collected,
		},
		queue: SchedulingCollectorQueueStatus{DroppedCount: 5},
	}
	svc := testSchedulingDiagnosticsService(nil, nil, store)
	result, err := svc.GetMetrics(context.Background(), SchedulingDiagnosticsQuery{Platform: PlatformOpenAI, Window: 5 * time.Minute})
	require.NoError(t, err)
	require.True(t, result.Partial)
	require.Contains(t, result.Missing, "openai_scheduler")
	require.Contains(t, result.Coverage.Sources, "redis_metrics")
	require.Equal(t, int64(9), result.Shared.SelectTotal)
	require.Equal(t, int64(7), result.Requests.SuccessTotal)
	require.Equal(t, int64(5), result.Queue.DroppedCount)
	require.Equal(t, "5m0s", result.Window)
	require.GreaterOrEqual(t, result.FreshnessMS, int64(3000))
}

func TestGetMetricsMissingRedisFallsBackToMemory(t *testing.T) {
	svc := testSchedulingDiagnosticsService(nil, nil, diagTestStore{metricsErr: errors.New("down")})
	result, err := svc.GetMetrics(context.Background(), SchedulingDiagnosticsQuery{})
	require.NoError(t, err)
	require.True(t, result.Partial)
	require.Contains(t, result.Missing, "redis_metrics")
	require.Contains(t, result.Coverage.Sources, "memory")
}

func TestGetRequestTraceStatuses(t *testing.T) {
	t.Run("sampled", func(t *testing.T) {
		svc := testSchedulingDiagnosticsService(nil, nil, diagTestStore{
			trace:       &SchedulingRequestTrace{RequestID: "req-1", Status: SchedulingTraceStatusSampled, Layer: openAIAccountScheduleLayerLoadBalance},
			traceStatus: SchedulingTraceStatusSampled,
		})
		result, err := svc.GetRequestTrace(context.Background(), "req-1")
		require.NoError(t, err)
		require.Equal(t, SchedulingTraceStatusSampled, result.Status)
		require.Equal(t, openAIAccountScheduleLayerLoadBalance, result.Layer)
		require.Contains(t, result.Coverage.Sources, "redis_traces")
	})
	t.Run("not_sampled", func(t *testing.T) {
		svc := testSchedulingDiagnosticsService(nil, nil, diagTestStore{traceStatus: SchedulingTraceStatusNotSampled})
		result, err := svc.GetRequestTrace(context.Background(), "req-2")
		require.NoError(t, err)
		require.Equal(t, SchedulingTraceStatusNotSampled, result.Status)
	})
	t.Run("expired", func(t *testing.T) {
		svc := testSchedulingDiagnosticsService(nil, nil, diagTestStore{traceStatus: SchedulingTraceStatusExpired})
		result, err := svc.GetRequestTrace(context.Background(), "req-3")
		require.NoError(t, err)
		require.Equal(t, SchedulingTraceStatusExpired, result.Status)
	})
	t.Run("evicted", func(t *testing.T) {
		svc := testSchedulingDiagnosticsService(nil, nil, diagTestStore{traceStatus: SchedulingTraceStatusEvicted})
		result, err := svc.GetRequestTrace(context.Background(), "req-4")
		require.NoError(t, err)
		require.Equal(t, SchedulingTraceStatusEvicted, result.Status)
	})
	t.Run("store missing", func(t *testing.T) {
		svc := testSchedulingDiagnosticsService(nil, nil, nil)
		result, err := svc.GetRequestTrace(context.Background(), "req-5")
		require.NoError(t, err)
		require.True(t, result.Partial)
		require.Contains(t, result.Missing, "redis_traces")
		require.Equal(t, SchedulingTraceStatusNotSampled, result.Status)
	})
}
