package service

import (
	"context"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestOpenAISelectUnchangedWhenDiagnosticsDisabled(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	restoreSchedulingDiagnosticsCollector(t)
	schedulingDiagnosticsCollectorInstance.Store(nil)

	accounts := []Account{{
		ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 5,
	}}
	scheduler := &defaultOpenAIAccountScheduler{
		service: &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{accounts: accounts}},
		stats:   newOpenAIAccountRuntimeStats(),
	}
	selection, decision, err := scheduler.Select(context.Background(), OpenAIAccountScheduleRequest{Platform: PlatformOpenAI})
	require.NoError(t, err)
	require.Equal(t, int64(1), decision.SelectedAccountID)
	require.Equal(t, int64(1), scheduler.SnapshotMetrics().SelectTotal)
	if selection != nil && selection.ReleaseFunc != nil {
		t.Cleanup(selection.ReleaseFunc)
	}

	empty := &defaultOpenAIAccountScheduler{
		service: &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{}},
		stats:   newOpenAIAccountRuntimeStats(),
	}
	_, _, err = empty.Select(context.Background(), OpenAIAccountScheduleRequest{Platform: PlatformOpenAI})
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
}

func TestOpenAISelectUnchangedWhenDiagnosticsEnabledButNotSampled(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	collector, _ := newTestDiagnosticsCollector(t, func(cfg *config.GatewaySchedulingDiagnosticsConfig) {
		cfg.SampleRate = 0
		cfg.AlwaysSampleErrors = false
	})

	accounts := []Account{{
		ID: 2, Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 5,
	}}
	scheduler := &defaultOpenAIAccountScheduler{
		service: &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{accounts: accounts}},
		stats:   newOpenAIAccountRuntimeStats(),
	}
	selection, decision, err := scheduler.Select(context.Background(), OpenAIAccountScheduleRequest{Platform: PlatformOpenAI})
	require.NoError(t, err)
	require.Equal(t, int64(2), decision.SelectedAccountID)
	require.Equal(t, int64(1), scheduler.SnapshotMetrics().SelectTotal)
	require.Empty(t, collector.queue)
	if selection != nil && selection.ReleaseFunc != nil {
		t.Cleanup(selection.ReleaseFunc)
	}

	empty := &defaultOpenAIAccountScheduler{
		service: &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{}},
		stats:   newOpenAIAccountRuntimeStats(),
	}
	_, _, err = empty.Select(context.Background(), OpenAIAccountScheduleRequest{Platform: PlatformOpenAI})
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.Empty(t, collector.queue)
}

type diagnosticsGatewayAccountRepo struct {
	schedulerTestOpenAIAccountRepo
}

func (diagnosticsGatewayAccountRepo) ListSchedulableUngroupedByPlatforms(context.Context, []string) ([]Account, error) {
	return nil, nil
}

func (diagnosticsGatewayAccountRepo) ListSchedulableByPlatforms(context.Context, []string) ([]Account, error) {
	return nil, nil
}

func (diagnosticsGatewayAccountRepo) ListSchedulableByGroupIDAndPlatforms(context.Context, int64, []string) ([]Account, error) {
	return nil, nil
}

func TestGatewaySelectUnchangedWhenDiagnosticsDisabled(t *testing.T) {
	restoreSchedulingDiagnosticsCollector(t)
	schedulingDiagnosticsCollectorInstance.Store(nil)
	svc := &GatewayService{cfg: &config.Config{}, accountRepo: diagnosticsGatewayAccountRepo{}}
	_, err := svc.SelectAccountWithLoadAwareness(context.Background(), nil, "", "", nil, "", 0)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
}

func TestGatewaySelectUnchangedWhenDiagnosticsEnabledButNotSampled(t *testing.T) {
	collector, _ := newTestDiagnosticsCollector(t, func(cfg *config.GatewaySchedulingDiagnosticsConfig) {
		cfg.SampleRate = 0
		cfg.AlwaysSampleErrors = false
	})
	svc := &GatewayService{cfg: &config.Config{}, accountRepo: diagnosticsGatewayAccountRepo{}}
	_, err := svc.SelectAccountWithLoadAwareness(context.Background(), nil, "", "", nil, "", 0)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.Empty(t, collector.queue)
}
