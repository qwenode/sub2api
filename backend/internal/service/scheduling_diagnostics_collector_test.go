package service

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func restoreSchedulingDiagnosticsCollector(t *testing.T) {
	t.Helper()
	prev := schedulingDiagnosticsCollectorInstance.Load()
	t.Cleanup(func() {
		schedulingDiagnosticsCollectorInstance.Store(prev)
	})
}

func newTestDiagnosticsCollector(t *testing.T, mutate func(*config.GatewaySchedulingDiagnosticsConfig)) (*schedulingDiagnosticsCollector, *miniredis.Miniredis) {
	t.Helper()
	restoreSchedulingDiagnosticsCollector(t)
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.Diagnostics = config.GatewaySchedulingDiagnosticsConfig{
		Enabled:               true,
		SampleRate:            1,
		RetentionSeconds:      60,
		MaxTraces:             100,
		MaxCandidatesPerTrace: 32,
		AlwaysSampleErrors:    true,
		FlushIntervalSeconds:  1,
	}
	if mutate != nil {
		mutate(&cfg.Gateway.Scheduling.Diagnostics)
	}
	collector := NewSchedulingDiagnosticsCollector(rdb, cfg)
	t.Cleanup(func() { collector.Stop() })
	return collector, mr
}

func TestSchedulingDiagnosticsCollectorTTLAndRequestLookup(t *testing.T) {
	collector, mr := newTestDiagnosticsCollector(t, func(cfg *config.GatewaySchedulingDiagnosticsConfig) {
		cfg.RetentionSeconds = 5
	})
	groupID := int64(4)
	collector.writeRecord(storedSchedulingTrace{
		RequestID:         "req-ttl",
		Platform:          PlatformOpenAI,
		GroupID:           &groupID,
		SelectedAccountID: 9,
		Layer:             openAIAccountScheduleLayerLoadBalance,
		Sampled:           true,
		WrittenAt:         time.Now().UTC(),
	})
	ttl := mr.TTL(schedulingDiagTraceKeyPrefix + "req-ttl")
	require.Greater(t, ttl, time.Duration(0))
	require.LessOrEqual(t, ttl, 5*time.Second)

	trace, status, err := collector.GetTrace(context.Background(), "req-ttl")
	require.NoError(t, err)
	require.Equal(t, SchedulingTraceStatusSampled, status)
	require.Equal(t, "req-ttl", trace.RequestID)
	require.Equal(t, int64(9), trace.SelectedAccountID)

	count, err := collector.GetAccountSampledSelectCount(context.Background(), 9, time.Now().UTC().Add(-time.Minute))
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
}

func TestSchedulingDiagnosticsCollectorEvictsOldestTraces(t *testing.T) {
	collector, _ := newTestDiagnosticsCollector(t, func(cfg *config.GatewaySchedulingDiagnosticsConfig) {
		cfg.MaxTraces = 1
	})
	now := time.Now().UTC()
	collector.writeRecord(storedSchedulingTrace{RequestID: "old", Sampled: true, WrittenAt: now.Add(-time.Second)})
	collector.writeRecord(storedSchedulingTrace{RequestID: "new", Sampled: true, WrittenAt: now})

	_, status, err := collector.GetTrace(context.Background(), "old")
	require.NoError(t, err)
	require.Equal(t, SchedulingTraceStatusEvicted, status)
	_, status, err = collector.GetTrace(context.Background(), "new")
	require.NoError(t, err)
	require.Equal(t, SchedulingTraceStatusSampled, status)
	require.Equal(t, int64(1), collector.QueueStatus().EvictedCount)
}

func TestSchedulingDiagnosticsCollectorQueueFullDrops(t *testing.T) {
	collector, _ := newTestDiagnosticsCollector(t, nil)
	for i := 0; i < schedulingDiagQueueSize; i++ {
		collector.queue <- storedSchedulingTrace{RequestID: strconv.Itoa(i)}
	}
	builder := &schedulingTraceBuilder{requestID: "overflow", sampled: true}
	finishSchedulingTrace(builder, OpenAIAccountScheduleDecision{SelectedAccountID: 1}, nil, nil)
	require.Equal(t, int64(1), collector.dropped.Load())
}

func TestSchedulingDiagnosticsCollectorForceSamplesFailures(t *testing.T) {
	collector, _ := newTestDiagnosticsCollector(t, func(cfg *config.GatewaySchedulingDiagnosticsConfig) {
		cfg.SampleRate = 0
	})
	ctx := context.WithValue(context.Background(), ctxkey.RequestID, "fail-req")
	ctx, builder := startSchedulingTrace(ctx, PlatformOpenAI, nil)
	require.NotNil(t, builder)
	require.True(t, builder.deferred)
	recordSchedulingTraceCandidateOn(builder, 3, "filter", SchedulingReasonRateLimited)
	require.Empty(t, builder.candidates)
	require.Len(t, builder.deferredCandidates, 1)

	finishSchedulingTrace(builder, OpenAIAccountScheduleDecision{}, nil, errors.New("no account"))
	require.Len(t, collector.queue, 1)
	record := <-collector.queue
	require.True(t, record.Failed)
	require.Equal(t, "fail-req", record.RequestID)
}

func TestSchedulingDiagnosticsCollectorTraceStatuses(t *testing.T) {
	collector, mr := newTestDiagnosticsCollector(t, func(cfg *config.GatewaySchedulingDiagnosticsConfig) {
		cfg.SampleRate = 0
	})
	ctx := context.Background()

	_, status, err := collector.GetTrace(ctx, "never")
	require.NoError(t, err)
	require.Equal(t, SchedulingTraceStatusNotSampled, status)

	require.NoError(t, mr.Set(schedulingDiagSeenKeyPrefix+"gone", schedulingDiagSeenSampled))
	_, status, err = collector.GetTrace(ctx, "gone")
	require.NoError(t, err)
	require.Equal(t, SchedulingTraceStatusExpired, status)
	require.Equal(t, int64(1), collector.expired.Load())

	collector.cfg.SampleRate = 1
	_, status, err = collector.GetTrace(ctx, "would-sample")
	require.NoError(t, err)
	require.Equal(t, SchedulingTraceStatusExpired, status)
}

func TestSchedulingDiagnosticsDisabledDoesNotAllocateBuilder(t *testing.T) {
	restoreSchedulingDiagnosticsCollector(t)
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.Diagnostics.Enabled = false
	_ = NewSchedulingDiagnosticsCollector(nil, cfg)
	ctx, builder := startSchedulingTrace(context.Background(), PlatformOpenAI, nil)
	require.Nil(t, builder)
	recordSchedulingTraceCandidate(ctx, 1, "filter", SchedulingReasonRateLimited)
	finishSchedulingTrace(builder, OpenAIAccountScheduleDecision{}, nil, errors.New("fail"))
}
