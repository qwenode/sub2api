package service

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type SchedulingWindowStats struct {
	SelectTotal    int64
	StickyHitTotal int64
	WaitTotal      int64
	SuccessTotal   int64
	FailureTotal   int64
	ReasonCounts   map[string]int64
	LayerCounts    map[string]int64
	CollectedAt    time.Time
}

type SchedulingDiagnosticsStore interface {
	GetAccountSampledSelectCount(ctx context.Context, accountID int64, from time.Time) (int64, error)
	GetGroupWindowStats(ctx context.Context, groupID int64, from time.Time) (SchedulingWindowStats, error)
	GetMetricsWindow(ctx context.Context, platform string, groupID *int64, from time.Time) (SchedulingWindowStats, error)
	GetTrace(ctx context.Context, requestID string) (*SchedulingRequestTrace, string, error)
	QueueStatus() SchedulingCollectorQueueStatus
}

type schedulingSharedMetrics struct {
	selectTotal    atomic.Int64
	stickyHitTotal atomic.Int64
	waitTotal      atomic.Int64
	successTotal   atomic.Int64
	failureTotal   atomic.Int64

	reasonMu     sync.Mutex
	reasonCounts map[string]int64
	layerMu      sync.Mutex
	layerCounts  map[string]int64
}

var schedulingSharedMetricsInstance schedulingSharedMetrics

func recordSchedulingSharedSelect() {
	schedulingSharedMetricsInstance.selectTotal.Add(1)
}

func recordSchedulingSharedStickyHit() {
	schedulingSharedMetricsInstance.stickyHitTotal.Add(1)
}

func recordSchedulingSharedWait() {
	schedulingSharedMetricsInstance.waitTotal.Add(1)
}

func recordSchedulingSharedSuccess() {
	schedulingSharedMetricsInstance.successTotal.Add(1)
}

func recordSchedulingSharedFailure() {
	schedulingSharedMetricsInstance.failureTotal.Add(1)
}

func recordSchedulingSharedReason(code string) {
	code = NormalizeSchedulingReasonCode(code)
	if code == "" {
		return
	}
	schedulingSharedMetricsInstance.reasonMu.Lock()
	if schedulingSharedMetricsInstance.reasonCounts == nil {
		schedulingSharedMetricsInstance.reasonCounts = make(map[string]int64)
	}
	schedulingSharedMetricsInstance.reasonCounts[code]++
	schedulingSharedMetricsInstance.reasonMu.Unlock()
}

func recordSchedulingSharedLayer(layer string) {
	if layer == "" {
		return
	}
	schedulingSharedMetricsInstance.layerMu.Lock()
	if schedulingSharedMetricsInstance.layerCounts == nil {
		schedulingSharedMetricsInstance.layerCounts = make(map[string]int64)
	}
	schedulingSharedMetricsInstance.layerCounts[layer]++
	schedulingSharedMetricsInstance.layerMu.Unlock()
}

func snapshotSchedulingSharedCounters() SchedulingSharedCounters {
	return SchedulingSharedCounters{
		SelectTotal:    schedulingSharedMetricsInstance.selectTotal.Load(),
		StickyHitTotal: schedulingSharedMetricsInstance.stickyHitTotal.Load(),
		WaitTotal:      schedulingSharedMetricsInstance.waitTotal.Load(),
		FailureTotal:   schedulingSharedMetricsInstance.failureTotal.Load(),
	}
}

func snapshotSchedulingSharedRequests() SchedulingRequestCounters {
	return SchedulingRequestCounters{
		SuccessTotal: schedulingSharedMetricsInstance.successTotal.Load(),
		FailureTotal: schedulingSharedMetricsInstance.failureTotal.Load(),
		WaitTotal:    schedulingSharedMetricsInstance.waitTotal.Load(),
	}
}

func snapshotSchedulingSharedReasonCounts() map[string]int64 {
	schedulingSharedMetricsInstance.reasonMu.Lock()
	defer schedulingSharedMetricsInstance.reasonMu.Unlock()
	if len(schedulingSharedMetricsInstance.reasonCounts) == 0 {
		return nil
	}
	out := make(map[string]int64, len(schedulingSharedMetricsInstance.reasonCounts))
	for code, count := range schedulingSharedMetricsInstance.reasonCounts {
		out[code] = count
	}
	return out
}

func snapshotSchedulingSharedLayerCounts() map[string]int64 {
	schedulingSharedMetricsInstance.layerMu.Lock()
	defer schedulingSharedMetricsInstance.layerMu.Unlock()
	if len(schedulingSharedMetricsInstance.layerCounts) == 0 {
		return nil
	}
	out := make(map[string]int64, len(schedulingSharedMetricsInstance.layerCounts))
	for name, count := range schedulingSharedMetricsInstance.layerCounts {
		out[name] = count
	}
	return out
}
