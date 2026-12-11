package admin

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

const (
	schedulingDiagnosticsDefaultWindow = 15 * time.Minute
	schedulingDiagnosticsMaxCandidates = 32
	schedulingDiagnosticsMaxRequestID  = 128
)

func (h *OpsHandler) GetSchedulingAccountDiagnostics(c *gin.Context) {
	if !h.requireSchedulingDiagnostics(c) {
		return
	}
	accountID, ok := parsePositivePathID(c, "Invalid account id")
	if !ok {
		return
	}
	query, ok := parseSchedulingDiagnosticsQuery(c)
	if !ok {
		return
	}
	result, err := h.diagnostics.GetAccountDiagnostics(c.Request.Context(), accountID, query)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, mapSchedulingAccountDiagnostics(result))
}

func (h *OpsHandler) GetSchedulingGroupDiagnostics(c *gin.Context) {
	if !h.requireSchedulingDiagnostics(c) {
		return
	}
	groupID, ok := parsePositivePathID(c, "Invalid group id")
	if !ok {
		return
	}
	query, ok := parseSchedulingDiagnosticsQuery(c)
	if !ok {
		return
	}
	result, err := h.diagnostics.GetGroupDiagnostics(c.Request.Context(), groupID, query)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, mapSchedulingGroupDiagnostics(result))
}

func (h *OpsHandler) GetSchedulingMetrics(c *gin.Context) {
	if !h.requireSchedulingDiagnostics(c) {
		return
	}
	query, ok := parseSchedulingDiagnosticsQuery(c)
	if !ok {
		return
	}
	result, err := h.diagnostics.GetMetrics(c.Request.Context(), query)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, mapSchedulingMetricsDiagnostics(result))
}

func (h *OpsHandler) GetSchedulingRequestTrace(c *gin.Context) {
	if !h.requireSchedulingDiagnostics(c) {
		return
	}
	requestID, ok := parseSchedulingRequestID(c)
	if !ok {
		return
	}
	result, err := h.diagnostics.GetRequestTrace(c.Request.Context(), requestID)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, mapSchedulingRequestTrace(result))
}

func (h *OpsHandler) requireSchedulingDiagnostics(c *gin.Context) bool {
	if h == nil || h.opsService == nil {
		response.Error(c, http.StatusServiceUnavailable, "Ops service not available")
		return false
	}
	if err := h.opsService.RequireMonitoringEnabled(c.Request.Context()); err != nil {
		response.ErrorFrom(c, err)
		return false
	}
	if h.diagnostics == nil {
		response.Error(c, http.StatusServiceUnavailable, "Scheduling diagnostics service not available")
		return false
	}
	return true
}

func parseSchedulingDiagnosticsQuery(c *gin.Context) (service.SchedulingDiagnosticsQuery, bool) {
	query := service.SchedulingDiagnosticsQuery{
		Platform: strings.TrimSpace(c.Query("platform")),
		Model:    strings.TrimSpace(c.Query("model")),
	}
	if v := strings.TrimSpace(c.Query("group_id")); v != "" {
		id, err := strconv.ParseInt(v, 10, 64)
		if err != nil || id <= 0 {
			response.BadRequest(c, "Invalid group_id")
			return query, false
		}
		query.GroupID = &id
	}
	window, ok := parseSchedulingDiagnosticsWindow(c.Query("window"))
	if !ok {
		response.BadRequest(c, "Invalid window")
		return query, false
	}
	query.Window = window
	return query, true
}

func parseSchedulingDiagnosticsWindow(v string) (time.Duration, bool) {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return schedulingDiagnosticsDefaultWindow, true
	}
	switch strings.ToLower(trimmed) {
	case "15min", "15m":
		return schedulingDiagnosticsDefaultWindow, true
	}
	duration, _, ok := parseOpsRealtimeWindow(trimmed)
	return duration, ok
}

func parsePositivePathID(c *gin.Context, invalidMessage string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimSpace(c.Param("id")), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, invalidMessage)
		return 0, false
	}
	return id, true
}

func parseSchedulingRequestID(c *gin.Context) (string, bool) {
	id := strings.TrimSpace(c.Param("request_id"))
	if id == "" || len(id) > schedulingDiagnosticsMaxRequestID {
		response.BadRequest(c, "Invalid request_id")
		return "", false
	}
	return id, true
}

type schedulingDiagnosticsMetaResponse struct {
	CollectedAt time.Time                             `json:"collected_at"`
	Source      string                                `json:"source"`
	Partial     bool                                  `json:"partial"`
	FreshnessMS int64                                 `json:"freshness_ms"`
	Coverage    service.SchedulingDiagnosticsCoverage `json:"coverage"`
	Sampling    service.SchedulingDiagnosticsSampling `json:"sampling"`
	Missing     []string                              `json:"missing,omitempty"`
	InstanceID  string                                `json:"instance_id,omitempty"`
}

type schedulingAccountDiagnosticsResponse struct {
	schedulingDiagnosticsMetaResponse
	AccountID          int64                                  `json:"account_id"`
	Name               string                                 `json:"name"`
	Platform           string                                 `json:"platform"`
	Type               string                                 `json:"type,omitempty"`
	GroupIDs           []int64                                `json:"group_ids"`
	Participation      service.SchedulingAccountParticipation `json:"participation"`
	Snapshot           service.SchedulingSnapshotMembership   `json:"snapshot"`
	Load               service.SchedulingAccountLoad          `json:"load"`
	BlockedUntil       service.SchedulingAccountBlockWindows  `json:"blocked_until"`
	Reasons            []service.SchedulingReason             `json:"reasons"`
	SampledSelectCount int64                                  `json:"sampled_select_count"`
}

type schedulingGroupDiagnosticsResponse struct {
	schedulingDiagnosticsMetaResponse
	GroupID            int64                            `json:"group_id"`
	AccountTotal       int                              `json:"account_total"`
	CurrentlyEligible  int                              `json:"currently_eligible"`
	ReasonCounts       []service.SchedulingReason       `json:"reason_counts"`
	Capacity           service.SchedulingAccountLoad    `json:"capacity"`
	Snapshot           service.SchedulingSnapshotHealth `json:"snapshot"`
	LayerDistribution  []service.SchedulingNamedCount   `json:"layer_distribution"`
	ReasonDistribution []service.SchedulingReason       `json:"reason_distribution"`
}

type schedulingMetricsDiagnosticsResponse struct {
	schedulingDiagnosticsMetaResponse
	Window       string                                 `json:"window"`
	Platform     string                                 `json:"platform,omitempty"`
	GroupID      *int64                                 `json:"group_id,omitempty"`
	OpenAI       service.SchedulingOpenAIMetrics        `json:"openai"`
	Shared       service.SchedulingSharedCounters       `json:"shared"`
	Requests     service.SchedulingRequestCounters      `json:"requests"`
	Waiting      int64                                  `json:"waiting"`
	Snapshot     service.SchedulingSnapshotHealth       `json:"snapshot"`
	Queue        service.SchedulingCollectorQueueStatus `json:"queue"`
	ReasonCounts []service.SchedulingReason             `json:"reason_counts"`
	MetricScope  string                                 `json:"metric_scope"`
}

type schedulingRequestTraceResponse struct {
	schedulingDiagnosticsMetaResponse
	RequestID           string                             `json:"request_id"`
	ClientRequestID     string                             `json:"client_request_id,omitempty"`
	Status              string                             `json:"status"`
	Platform            string                             `json:"platform,omitempty"`
	GroupID             *int64                             `json:"group_id,omitempty"`
	Layer               string                             `json:"layer,omitempty"`
	StickyPreviousHit   bool                               `json:"sticky_previous_hit"`
	StickySessionHit    bool                               `json:"sticky_session_hit"`
	CandidateCount      int                                `json:"candidate_count"`
	TopK                int                                `json:"top_k,omitempty"`
	LatencyMs           int64                              `json:"latency_ms,omitempty"`
	LoadSkew            float64                            `json:"load_skew,omitempty"`
	SelectedAccountID   int64                              `json:"selected_account_id,omitempty"`
	SelectedAccountType string                             `json:"selected_account_type,omitempty"`
	WaitPlan            *service.SchedulingWaitPlan        `json:"wait_plan,omitempty"`
	Candidates          []service.SchedulingTraceCandidate `json:"candidates,omitempty"`
	Failed              bool                               `json:"failed"`
}

func mapSchedulingDiagnosticsMeta(meta service.SchedulingDiagnosticsMeta) schedulingDiagnosticsMetaResponse {
	return schedulingDiagnosticsMetaResponse{
		CollectedAt: meta.CollectedAt,
		Source:      meta.Source,
		Partial:     meta.Partial,
		FreshnessMS: meta.FreshnessMS,
		Coverage:    meta.Coverage,
		Sampling:    meta.Sampling,
		Missing:     meta.Missing,
		InstanceID:  meta.InstanceID,
	}
}

func mapSchedulingAccountDiagnostics(result *service.SchedulingAccountDiagnostics) schedulingAccountDiagnosticsResponse {
	if result == nil {
		return schedulingAccountDiagnosticsResponse{
			GroupIDs: []int64{},
			Reasons:  []service.SchedulingReason{},
		}
	}
	return schedulingAccountDiagnosticsResponse{
		schedulingDiagnosticsMetaResponse: mapSchedulingDiagnosticsMeta(result.SchedulingDiagnosticsMeta),
		AccountID:                         result.AccountID,
		Name:                              result.Name,
		Platform:                          result.Platform,
		Type:                              result.Type,
		GroupIDs:                          append([]int64{}, result.GroupIDs...),
		Participation:                     result.Participation,
		Snapshot:                          result.Snapshot,
		Load:                              result.Load,
		BlockedUntil:                      result.BlockedUntil,
		Reasons:                           append([]service.SchedulingReason{}, result.Reasons...),
		SampledSelectCount:                result.SampledSelectCount,
	}
}

func mapSchedulingGroupDiagnostics(result *service.SchedulingGroupDiagnostics) schedulingGroupDiagnosticsResponse {
	if result == nil {
		return schedulingGroupDiagnosticsResponse{
			ReasonCounts:       []service.SchedulingReason{},
			LayerDistribution:  []service.SchedulingNamedCount{},
			ReasonDistribution: []service.SchedulingReason{},
		}
	}
	return schedulingGroupDiagnosticsResponse{
		schedulingDiagnosticsMetaResponse: mapSchedulingDiagnosticsMeta(result.SchedulingDiagnosticsMeta),
		GroupID:                           result.GroupID,
		AccountTotal:                      result.AccountTotal,
		CurrentlyEligible:                 result.CurrentlyEligible,
		ReasonCounts:                      append([]service.SchedulingReason{}, result.ReasonCounts...),
		Capacity:                          result.Capacity,
		Snapshot:                          result.Snapshot,
		LayerDistribution:                 append([]service.SchedulingNamedCount{}, result.LayerDistribution...),
		ReasonDistribution:                append([]service.SchedulingReason{}, result.ReasonDistribution...),
	}
}

func mapSchedulingMetricsDiagnostics(result *service.SchedulingMetricsDiagnostics) schedulingMetricsDiagnosticsResponse {
	if result == nil {
		return schedulingMetricsDiagnosticsResponse{
			ReasonCounts: []service.SchedulingReason{},
		}
	}
	return schedulingMetricsDiagnosticsResponse{
		schedulingDiagnosticsMetaResponse: mapSchedulingDiagnosticsMeta(result.SchedulingDiagnosticsMeta),
		Window:                            result.Window,
		Platform:                          result.Platform,
		GroupID:                           result.GroupID,
		OpenAI:                            result.OpenAI,
		Shared:                            result.Shared,
		Requests:                          result.Requests,
		Waiting:                           result.Waiting,
		Snapshot:                          result.Snapshot,
		Queue:                             result.Queue,
		ReasonCounts:                      append([]service.SchedulingReason{}, result.ReasonCounts...),
		MetricScope:                       result.MetricScope,
	}
}

func mapSchedulingRequestTrace(result *service.SchedulingRequestTrace) schedulingRequestTraceResponse {
	if result == nil {
		return schedulingRequestTraceResponse{Status: service.SchedulingTraceStatusNotSampled}
	}
	candidates := result.Candidates
	if len(candidates) > schedulingDiagnosticsMaxCandidates {
		candidates = candidates[:schedulingDiagnosticsMaxCandidates]
	}
	out := schedulingRequestTraceResponse{
		schedulingDiagnosticsMetaResponse: mapSchedulingDiagnosticsMeta(result.SchedulingDiagnosticsMeta),
		RequestID:                         result.RequestID,
		ClientRequestID:                   result.ClientRequestID,
		Status:                            result.Status,
		Platform:                          result.Platform,
		GroupID:                           result.GroupID,
		Layer:                             result.Layer,
		StickyPreviousHit:                 result.StickyPreviousHit,
		StickySessionHit:                  result.StickySessionHit,
		CandidateCount:                    result.CandidateCount,
		TopK:                              result.TopK,
		LatencyMs:                         result.LatencyMs,
		LoadSkew:                          result.LoadSkew,
		SelectedAccountID:                 result.SelectedAccountID,
		SelectedAccountType:               result.SelectedAccountType,
		WaitPlan:                          result.WaitPlan,
		Failed:                            result.Failed,
	}
	if len(candidates) > 0 {
		out.Candidates = append([]service.SchedulingTraceCandidate(nil), candidates...)
	}
	return out
}
