package service

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/cespare/xxhash/v2"
	"github.com/redis/go-redis/v9"
)

const (
	schedulingDiagTraceKeyPrefix = "sched:diag:trace:"
	schedulingDiagSeenKeyPrefix  = "sched:diag:seen:"
	schedulingDiagIndexKey       = "sched:diag:index"
	schedulingDiagAccountPrefix  = "sched:diag:acct:"
	schedulingDiagGroupPrefix    = "sched:diag:grp:"
	schedulingDiagMetricsPrefix  = "sched:diag:met:"
	schedulingDiagSeenSampled    = "sampled"
	schedulingDiagSeenEvicted    = "evicted"
	schedulingDiagQueueSize      = 1024
	schedulingDiagRedisTimeout   = 2 * time.Second
)

type schedulingTraceBuilderKey struct{}

type schedulingTraceBuilder struct {
	requestID          string
	clientRequestID    string
	platform           string
	groupID            *int64
	sampled            bool
	deferred           bool
	done               bool
	maxCandidates      int
	candidates         []SchedulingTraceCandidate
	deferredCandidates []SchedulingTraceCandidate
	waitPlan           *SchedulingWaitPlan
}

type storedSchedulingTrace struct {
	RequestID           string                     `json:"request_id"`
	ClientRequestID     string                     `json:"client_request_id,omitempty"`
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
	Sampled             bool                       `json:"sampled"`
	WrittenAt           time.Time                  `json:"written_at"`
}

type schedulingDiagnosticsCollector struct {
	cfg        config.GatewaySchedulingDiagnosticsConfig
	rdb        redis.Cmdable
	queue      chan storedSchedulingTrace
	stopCh     chan struct{}
	wg         sync.WaitGroup
	dropped    atomic.Int64
	encodeFail atomic.Int64
	expired    atomic.Int64
	evicted    atomic.Int64
	lastFlush  atomic.Int64
	stopOnce   sync.Once
}

var schedulingDiagnosticsCollectorInstance atomic.Pointer[schedulingDiagnosticsCollector]

var schedulingDiagTrimIndexScript = redis.NewScript(`
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
local extra = redis.call('ZCARD', KEYS[1]) - tonumber(ARGV[3])
if extra > 0 then
  local evicted = redis.call('ZRANGE', KEYS[1], 0, extra - 1)
  redis.call('ZREMRANGEBYRANK', KEYS[1], 0, extra - 1)
  return evicted
end
return {}
`)

func NewSchedulingDiagnosticsCollector(rdb redis.Cmdable, cfg *config.Config) *schedulingDiagnosticsCollector {
	diag := config.GatewaySchedulingDiagnosticsConfig{
		SampleRate:            0.01,
		RetentionSeconds:      900,
		MaxTraces:             10000,
		MaxCandidatesPerTrace: 32,
		AlwaysSampleErrors:    true,
		FlushIntervalSeconds:  1,
	}
	if cfg != nil {
		diag = cfg.Gateway.Scheduling.Diagnostics
	}
	c := &schedulingDiagnosticsCollector{
		cfg:    diag,
		rdb:    rdb,
		queue:  make(chan storedSchedulingTrace, schedulingDiagQueueSize),
		stopCh: make(chan struct{}),
	}
	schedulingDiagnosticsCollectorInstance.Store(c)
	return c
}

func (c *schedulingDiagnosticsCollector) Start() {
	if c == nil {
		return
	}
	c.wg.Add(1)
	go c.runWorker()
}

func (c *schedulingDiagnosticsCollector) Stop() {
	if c == nil {
		return
	}
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	c.wg.Wait()
}

func (c *schedulingDiagnosticsCollector) enabled() bool {
	return c != nil && c.cfg.Enabled
}

func startSchedulingTrace(ctx context.Context, platform string, groupID *int64) (context.Context, *schedulingTraceBuilder) {
	c := schedulingDiagnosticsCollectorInstance.Load()
	if c == nil || !c.enabled() {
		return ctx, nil
	}
	if existing := schedulingTraceBuilderFromCtx(ctx); existing != nil {
		return ctx, existing
	}
	requestID, clientRequestID := schedulingRequestIDsFromCtx(ctx)
	sampled := c.shouldSample(requestID, false)
	builder := &schedulingTraceBuilder{
		requestID:       requestID,
		clientRequestID: clientRequestID,
		platform:        platform,
		groupID:         cloneGroupID(groupID),
		maxCandidates:   c.cfg.MaxCandidatesPerTrace,
		deferred:        !sampled,
		sampled:         sampled,
	}
	if builder.maxCandidates <= 0 {
		builder.maxCandidates = 32
	}
	return context.WithValue(ctx, schedulingTraceBuilderKey{}, builder), builder
}

func schedulingTraceBuilderFromCtx(ctx context.Context) *schedulingTraceBuilder {
	if ctx == nil {
		return nil
	}
	builder, _ := ctx.Value(schedulingTraceBuilderKey{}).(*schedulingTraceBuilder)
	return builder
}

func recordSchedulingTraceCandidate(ctx context.Context, accountID int64, stage, reason string) {
	recordSchedulingTraceCandidateOn(schedulingTraceBuilderFromCtx(ctx), accountID, stage, reason)
}

func recordSchedulingTraceCandidateOn(builder *schedulingTraceBuilder, accountID int64, stage, reason string) {
	if builder == nil || accountID <= 0 {
		return
	}
	item := SchedulingTraceCandidate{AccountID: accountID, Stage: stage}
	if reason != "" {
		r := NewSchedulingReason(reason)
		item.Reason = &r
	}
	if !builder.sampled {
		if len(builder.deferredCandidates) < 8 {
			builder.deferredCandidates = append(builder.deferredCandidates, item)
		}
		return
	}
	if len(builder.candidates) >= builder.maxCandidates {
		return
	}
	builder.candidates = append(builder.candidates, item)
}

func finishSchedulingTrace(builder *schedulingTraceBuilder, decision OpenAIAccountScheduleDecision, selection *AccountSelectionResult, err error) {
	c := schedulingDiagnosticsCollectorInstance.Load()
	if c == nil || !c.enabled() || builder == nil || builder.done {
		return
	}
	builder.done = true
	failed := err != nil
	if failed && builder.deferred && c.cfg.AlwaysSampleErrors {
		builder.sampled = true
		builder.candidates = append(builder.candidates, builder.deferredCandidates...)
	}
	if selection != nil && selection.WaitPlan != nil {
		builder.waitPlan = &SchedulingWaitPlan{
			AccountID:  selection.WaitPlan.AccountID,
			MaxWaiting: selection.WaitPlan.MaxWaiting,
			TimeoutMS:  selection.WaitPlan.Timeout.Milliseconds(),
			Kind:       "wait",
		}
	}
	if selection != nil && selection.stickySessionHit && decision.Layer == "" {
		decision.Layer = openAIAccountScheduleLayerSessionSticky
		decision.StickySessionHit = true
	}
	if selection != nil && selection.Account != nil && decision.SelectedAccountID == 0 {
		decision.SelectedAccountID = selection.Account.ID
		decision.SelectedAccountType = selection.Account.Type
	}
	candidates := builder.candidates
	if !builder.sampled {
		candidates = builder.deferredCandidates
	}
	record := storedSchedulingTrace{
		RequestID:           builder.requestID,
		ClientRequestID:     builder.clientRequestID,
		Platform:            builder.platform,
		GroupID:             builder.groupID,
		Layer:               decision.Layer,
		StickyPreviousHit:   decision.StickyPreviousHit,
		StickySessionHit:    decision.StickySessionHit,
		CandidateCount:      decision.CandidateCount,
		TopK:                decision.TopK,
		LatencyMs:           decision.LatencyMs,
		LoadSkew:            decision.LoadSkew,
		SelectedAccountID:   decision.SelectedAccountID,
		SelectedAccountType: decision.SelectedAccountType,
		WaitPlan:            builder.waitPlan,
		Candidates:          candidates,
		Failed:              failed,
		Sampled:             builder.sampled,
		WrittenAt:           time.Now().UTC(),
	}
	if record.CandidateCount == 0 {
		record.CandidateCount = len(record.Candidates)
	}
	if record.RequestID == "" {
		record.RequestID = record.ClientRequestID
	}
	if record.RequestID == "" {
		return
	}
	recordSchedulingSharedSelect()
	if failed {
		recordSchedulingSharedFailure()
	} else {
		recordSchedulingSharedSuccess()
	}
	if decision.StickySessionHit || decision.StickyPreviousHit {
		recordSchedulingSharedStickyHit()
	}
	if record.WaitPlan != nil {
		recordSchedulingSharedWait()
	}
	if decision.Layer != "" {
		recordSchedulingSharedLayer(decision.Layer)
	}
	for _, candidate := range record.Candidates {
		if candidate.Reason != nil && candidate.Reason.Code != "" {
			recordSchedulingSharedReason(candidate.Reason.Code)
		}
	}
	select {
	case c.queue <- record:
	default:
		c.dropped.Add(1)
	}
}

func (c *schedulingDiagnosticsCollector) shouldSample(requestID string, failed bool) bool {
	if c == nil || !c.cfg.Enabled {
		return false
	}
	if failed && c.cfg.AlwaysSampleErrors {
		return true
	}
	if c.cfg.SampleRate <= 0 {
		return false
	}
	if c.cfg.SampleRate >= 1 {
		return true
	}
	if requestID == "" {
		return false
	}
	return float64(xxhash.Sum64String(requestID)%1_000_000) < c.cfg.SampleRate*1_000_000
}

func (c *schedulingDiagnosticsCollector) runWorker() {
	defer c.wg.Done()
	for {
		select {
		case <-c.stopCh:
			return
		case record := <-c.queue:
			c.writeRecord(record)
		}
	}
}

func (c *schedulingDiagnosticsCollector) writeRecord(record storedSchedulingTrace) {
	if c.rdb == nil {
		return
	}
	payload, err := json.Marshal(record)
	if err != nil {
		c.encodeFail.Add(1)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), schedulingDiagRedisTimeout)
	defer cancel()
	ttl := time.Duration(c.cfg.RetentionSeconds) * time.Second
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	pipe := c.rdb.TxPipeline()
	if record.Sampled {
		pipe.Set(ctx, schedulingDiagTraceKeyPrefix+record.RequestID, payload, ttl)
		pipe.Set(ctx, schedulingDiagSeenKeyPrefix+record.RequestID, schedulingDiagSeenSampled, ttl)
	}
	minute := strconv.FormatInt(record.WrittenAt.Unix()/60, 10)
	if record.Sampled && record.SelectedAccountID > 0 {
		acctKey := schedulingDiagAccountPrefix + strconv.FormatInt(record.SelectedAccountID, 10) + ":" + minute
		pipe.Incr(ctx, acctKey)
		pipe.Expire(ctx, acctKey, ttl)
	}
	if record.GroupID != nil && *record.GroupID > 0 {
		groupKey := schedulingDiagGroupPrefix + strconv.FormatInt(*record.GroupID, 10) + ":" + minute
		c.incrWindowHash(ctx, pipe, groupKey, record, ttl)
	}
	metricsKey := schedulingDiagMetricsPrefix + metricsBucket(record.Platform, record.GroupID) + ":" + minute
	c.incrWindowHash(ctx, pipe, metricsKey, record, ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return
	}
	if record.Sampled {
		c.trimIndex(ctx, record.RequestID, record.WrittenAt, ttl)
	}
	c.lastFlush.Store(time.Now().UnixNano())
}

func (c *schedulingDiagnosticsCollector) incrWindowHash(ctx context.Context, pipe redis.Pipeliner, key string, record storedSchedulingTrace, ttl time.Duration) {
	pipe.HIncrBy(ctx, key, "select_total", 1)
	if record.Failed {
		pipe.HIncrBy(ctx, key, "failure_total", 1)
	} else {
		pipe.HIncrBy(ctx, key, "success_total", 1)
	}
	if record.StickySessionHit || record.StickyPreviousHit {
		pipe.HIncrBy(ctx, key, "sticky_hit_total", 1)
	}
	if record.WaitPlan != nil {
		pipe.HIncrBy(ctx, key, "wait_total", 1)
	}
	if record.Layer != "" {
		pipe.HIncrBy(ctx, key, "layer:"+record.Layer, 1)
	}
	for _, candidate := range record.Candidates {
		if candidate.Reason != nil && candidate.Reason.Code != "" {
			pipe.HIncrBy(ctx, key, "reason:"+candidate.Reason.Code, 1)
		}
	}
	pipe.Expire(ctx, key, ttl)
}

func (c *schedulingDiagnosticsCollector) trimIndex(ctx context.Context, requestID string, writtenAt time.Time, ttl time.Duration) {
	maxTraces := c.cfg.MaxTraces
	if maxTraces <= 0 {
		maxTraces = 10000
	}
	evicted, err := schedulingDiagTrimIndexScript.Run(ctx, c.rdb, []string{schedulingDiagIndexKey},
		writtenAt.UnixMilli(), requestID, maxTraces).StringSlice()
	if err != nil {
		return
	}
	for _, id := range evicted {
		_ = c.rdb.Del(ctx, schedulingDiagTraceKeyPrefix+id).Err()
		_ = c.rdb.Set(ctx, schedulingDiagSeenKeyPrefix+id, schedulingDiagSeenEvicted, ttl).Err()
		c.evicted.Add(1)
	}
}

func (c *schedulingDiagnosticsCollector) GetAccountSampledSelectCount(ctx context.Context, accountID int64, from time.Time) (int64, error) {
	if c == nil || c.rdb == nil {
		return 0, errSchedulingDiagnosticsStoreUnavailable
	}
	keys := minuteKeys(schedulingDiagAccountPrefix+strconv.FormatInt(accountID, 10)+":", from, time.Now().UTC())
	if len(keys) == 0 {
		return 0, nil
	}
	values, err := c.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return 0, err
	}
	var total int64
	for _, value := range values {
		total += redisIntValue(value)
	}
	return total, nil
}

func (c *schedulingDiagnosticsCollector) GetGroupWindowStats(ctx context.Context, groupID int64, from time.Time) (SchedulingWindowStats, error) {
	prefix := schedulingDiagGroupPrefix + strconv.FormatInt(groupID, 10) + ":"
	return c.getWindowStats(ctx, prefix, from)
}

func (c *schedulingDiagnosticsCollector) GetMetricsWindow(ctx context.Context, platform string, groupID *int64, from time.Time) (SchedulingWindowStats, error) {
	prefix := schedulingDiagMetricsPrefix + metricsBucket(platform, groupID) + ":"
	return c.getWindowStats(ctx, prefix, from)
}

func (c *schedulingDiagnosticsCollector) getWindowStats(ctx context.Context, prefix string, from time.Time) (SchedulingWindowStats, error) {
	if c == nil || c.rdb == nil {
		return SchedulingWindowStats{}, errSchedulingDiagnosticsStoreUnavailable
	}
	now := time.Now().UTC()
	stats := SchedulingWindowStats{ReasonCounts: map[string]int64{}, LayerCounts: map[string]int64{}, CollectedAt: now}
	keys := minuteKeys(prefix, from, now)
	for _, key := range keys {
		fields, err := c.rdb.HGetAll(ctx, key).Result()
		if err != nil {
			return SchedulingWindowStats{}, err
		}
		for field, raw := range fields {
			n, _ := strconv.ParseInt(raw, 10, 64)
			switch {
			case field == "select_total":
				stats.SelectTotal += n
			case field == "sticky_hit_total":
				stats.StickyHitTotal += n
			case field == "wait_total":
				stats.WaitTotal += n
			case field == "success_total":
				stats.SuccessTotal += n
			case field == "failure_total":
				stats.FailureTotal += n
			case strings.HasPrefix(field, "reason:"):
				stats.ReasonCounts[strings.TrimPrefix(field, "reason:")] += n
			case strings.HasPrefix(field, "layer:"):
				stats.LayerCounts[strings.TrimPrefix(field, "layer:")] += n
			}
		}
	}
	return stats, nil
}

func (c *schedulingDiagnosticsCollector) GetTrace(ctx context.Context, requestID string) (*SchedulingRequestTrace, string, error) {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return nil, SchedulingTraceStatusNotSampled, nil
	}
	if c == nil || c.rdb == nil {
		return nil, SchedulingTraceStatusNotSampled, errSchedulingDiagnosticsStoreUnavailable
	}
	raw, err := c.rdb.Get(ctx, schedulingDiagTraceKeyPrefix+requestID).Bytes()
	if err == nil {
		var stored storedSchedulingTrace
		if unmarshalErr := json.Unmarshal(raw, &stored); unmarshalErr != nil {
			return nil, SchedulingTraceStatusNotSampled, unmarshalErr
		}
		trace := stored.toRequestTrace()
		return &trace, SchedulingTraceStatusSampled, nil
	}
	if err != redis.Nil {
		return nil, SchedulingTraceStatusNotSampled, err
	}
	seen, seenErr := c.rdb.Get(ctx, schedulingDiagSeenKeyPrefix+requestID).Result()
	if seenErr == nil {
		switch seen {
		case schedulingDiagSeenEvicted:
			return nil, SchedulingTraceStatusEvicted, nil
		case schedulingDiagSeenSampled:
			c.expired.Add(1)
			return nil, SchedulingTraceStatusExpired, nil
		}
	}
	if seenErr != nil && seenErr != redis.Nil {
		return nil, SchedulingTraceStatusNotSampled, seenErr
	}
	if c.shouldSample(requestID, false) {
		c.expired.Add(1)
		return nil, SchedulingTraceStatusExpired, nil
	}
	return nil, SchedulingTraceStatusNotSampled, nil
}

func (c *schedulingDiagnosticsCollector) QueueStatus() SchedulingCollectorQueueStatus {
	status := SchedulingCollectorQueueStatus{
		DroppedCount:    c.dropped.Load(),
		EncodeFailCount: c.encodeFail.Load(),
		ExpiredCount:    c.expired.Load(),
		EvictedCount:    c.evicted.Load(),
	}
	if nanos := c.lastFlush.Load(); nanos > 0 {
		t := time.Unix(0, nanos).UTC()
		status.LastFlushAt = &t
	}
	return status
}

func (stored storedSchedulingTrace) toRequestTrace() SchedulingRequestTrace {
	trace := SchedulingRequestTrace{
		RequestID:           stored.RequestID,
		ClientRequestID:     stored.ClientRequestID,
		Status:              SchedulingTraceStatusSampled,
		Platform:            stored.Platform,
		GroupID:             stored.GroupID,
		Layer:               stored.Layer,
		StickyPreviousHit:   stored.StickyPreviousHit,
		StickySessionHit:    stored.StickySessionHit,
		CandidateCount:      stored.CandidateCount,
		TopK:                stored.TopK,
		LatencyMs:           stored.LatencyMs,
		LoadSkew:            stored.LoadSkew,
		SelectedAccountID:   stored.SelectedAccountID,
		SelectedAccountType: stored.SelectedAccountType,
		WaitPlan:            stored.WaitPlan,
		Candidates:          stored.Candidates,
		Failed:              stored.Failed,
	}
	trace.CollectedAt = stored.WrittenAt
	trace.Source = SchedulingDiagnosticsSourceRedis
	return trace
}

func schedulingRequestIDsFromCtx(ctx context.Context) (string, string) {
	if ctx == nil {
		return "", ""
	}
	requestID, _ := ctx.Value(ctxkey.RequestID).(string)
	clientRequestID, _ := ctx.Value(ctxkey.ClientRequestID).(string)
	return strings.TrimSpace(requestID), strings.TrimSpace(clientRequestID)
}

func cloneGroupID(groupID *int64) *int64 {
	if groupID == nil {
		return nil
	}
	id := *groupID
	return &id
}

func metricsBucket(platform string, groupID *int64) string {
	platform = strings.TrimSpace(platform)
	if platform == "" {
		platform = "_"
	}
	group := "0"
	if groupID != nil && *groupID > 0 {
		group = strconv.FormatInt(*groupID, 10)
	}
	return platform + ":" + group
}

func minuteKeys(prefix string, from, to time.Time) []string {
	if to.Before(from) {
		from, to = to, from
	}
	start := from.Unix() / 60
	end := to.Unix() / 60
	if end-start > 24*60 {
		start = end - 24*60
	}
	keys := make([]string, 0, end-start+1)
	for minute := start; minute <= end; minute++ {
		keys = append(keys, prefix+strconv.FormatInt(minute, 10))
	}
	return keys
}

func redisIntValue(value any) int64 {
	switch typed := value.(type) {
	case nil:
		return 0
	case string:
		n, _ := strconv.ParseInt(typed, 10, 64)
		return n
	case []byte:
		n, _ := strconv.ParseInt(string(typed), 10, 64)
		return n
	default:
		return 0
	}
}

var errSchedulingDiagnosticsStoreUnavailable = errors.New("scheduling diagnostics store unavailable")
