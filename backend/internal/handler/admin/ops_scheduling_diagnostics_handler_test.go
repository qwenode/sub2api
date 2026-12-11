package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type handlerDiagStore struct {
	accountCount int64
	accountErr   error
	groupStats   service.SchedulingWindowStats
	metrics      service.SchedulingWindowStats
	trace        *service.SchedulingRequestTrace
	traceStatus  string
}

func (s handlerDiagStore) GetAccountSampledSelectCount(context.Context, int64, time.Time) (int64, error) {
	return s.accountCount, s.accountErr
}
func (s handlerDiagStore) GetGroupWindowStats(context.Context, int64, time.Time) (service.SchedulingWindowStats, error) {
	return s.groupStats, nil
}
func (s handlerDiagStore) GetMetricsWindow(context.Context, string, *int64, time.Time) (service.SchedulingWindowStats, error) {
	return s.metrics, nil
}
func (s handlerDiagStore) GetTrace(context.Context, string) (*service.SchedulingRequestTrace, string, error) {
	return s.trace, s.traceStatus, nil
}
func (s handlerDiagStore) QueueStatus() service.SchedulingCollectorQueueStatus {
	return service.SchedulingCollectorQueueStatus{}
}

type handlerDiagAccountRepo struct {
	service.AccountRepository
	account *service.Account
}

func (r handlerDiagAccountRepo) GetByID(context.Context, int64) (*service.Account, error) {
	if r.account == nil {
		return nil, service.ErrAccountNotFound
	}
	copy := *r.account
	return &copy, nil
}

type handlerDiagGroupRepo struct {
	service.GroupRepository
	group *service.Group
}

func (r handlerDiagGroupRepo) GetByIDLite(context.Context, int64) (*service.Group, error) {
	if r.group == nil {
		return nil, service.ErrGroupNotFound
	}
	copy := *r.group
	return &copy, nil
}

func newSchedulingDiagnosticsHandler(t *testing.T, opsCfg *config.Config, store service.SchedulingDiagnosticsStore, account *service.Account, group *service.Group) *OpsHandler {
	t.Helper()
	if opsCfg == nil {
		opsCfg = &config.Config{Ops: config.OpsConfig{Enabled: true}}
	}
	ops := service.NewOpsService(nil, nil, opsCfg, nil, nil, nil, nil, nil, nil, nil, nil)
	diag := service.NewSchedulingDiagnosticsService(opsCfg, handlerDiagAccountRepo{account: account}, handlerDiagGroupRepo{group: group}, nil, nil, ops, nil, nil, store)
	h := NewOpsHandler(ops)
	h.SetSchedulingDiagnosticsService(diag)
	return h
}

func newSchedulingDiagnosticsRouter(h *OpsHandler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/accounts/:id", h.GetSchedulingAccountDiagnostics)
	r.GET("/groups/:id", h.GetSchedulingGroupDiagnostics)
	r.GET("/metrics", h.GetSchedulingMetrics)
	r.GET("/requests/:request_id", h.GetSchedulingRequestTrace)
	return r
}

func TestSchedulingDiagnosticsHandlerUnavailableAndOpsDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	t.Run("ops nil", func(t *testing.T) {
		r := newSchedulingDiagnosticsRouter(NewOpsHandler(nil))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
	})
	t.Run("diagnostics nil", func(t *testing.T) {
		ops := service.NewOpsService(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		r := newSchedulingDiagnosticsRouter(NewOpsHandler(ops))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
	})
	t.Run("ops disabled", func(t *testing.T) {
		h := newSchedulingDiagnosticsHandler(t, &config.Config{Ops: config.OpsConfig{Enabled: false}}, handlerDiagStore{}, nil, nil)
		r := newSchedulingDiagnosticsRouter(h)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		require.Equal(t, http.StatusNotFound, w.Code)
	})
}

func TestSchedulingDiagnosticsHandlerRejectsInvalidParams(t *testing.T) {
	h := newSchedulingDiagnosticsHandler(t, nil, handlerDiagStore{}, &service.Account{ID: 1, Status: "active", Schedulable: true}, &service.Group{ID: 2})
	r := newSchedulingDiagnosticsRouter(h)
	for _, path := range []string{
		"/accounts/0",
		"/accounts/-1",
		"/accounts/abc",
		"/groups/0",
		"/metrics?group_id=0",
		"/metrics?window=2min",
		"/requests/" + strings.Repeat("x", 129),
	} {
		t.Run(path, func(t *testing.T) {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			require.Equal(t, http.StatusBadRequest, w.Code, path)
		})
	}
}

func TestSchedulingDiagnosticsHandlerPartialAndNoSecrets(t *testing.T) {
	until := time.Now().UTC().Add(time.Hour)
	account := &service.Account{
		ID:               11,
		Name:             "prod",
		Platform:         "anthropic",
		Status:           "active",
		Schedulable:      true,
		GroupIDs:         []int64{5},
		Credentials:      map[string]any{"api_key": "sk-secret", "session": "sess-secret"},
		RateLimitResetAt: &until,
	}
	h := newSchedulingDiagnosticsHandler(t, nil, handlerDiagStore{accountErr: errSchedulingStoreDown{}}, account, &service.Group{ID: 5, Platform: "anthropic"})
	r := newSchedulingDiagnosticsRouter(h)

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/accounts/11?window=15min", nil))
	require.Equal(t, http.StatusOK, w.Code)
	body := w.Body.String()
	require.NotContains(t, body, "sk-secret")
	require.NotContains(t, body, "sess-secret")
	require.NotContains(t, body, "Authorization")
	require.Contains(t, body, `"partial":true`)
	require.Contains(t, body, `"collected_at"`)
	require.Contains(t, body, `"coverage"`)
	require.Contains(t, body, `"sampling"`)

	var envelope struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &envelope))
	_, hasCreds := envelope.Data["credentials"]
	require.False(t, hasCreds)
}

func TestSchedulingDiagnosticsHandlerRequestTraceStatuses(t *testing.T) {
	h := newSchedulingDiagnosticsHandler(t, nil, handlerDiagStore{
		traceStatus: service.SchedulingTraceStatusEvicted,
	}, nil, nil)
	r := newSchedulingDiagnosticsRouter(h)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/requests/abc", nil))
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"status":"evicted"`)
	require.Contains(t, w.Body.String(), `"freshness_ms"`)
}

type errSchedulingStoreDown struct{}

func (errSchedulingStoreDown) Error() string { return "redis down" }
