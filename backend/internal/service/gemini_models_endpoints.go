package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/gemini"
	"github.com/Wei-Shaw/sub2api/internal/pkg/geminicli"
	"github.com/Wei-Shaw/sub2api/internal/pkg/googleapi"
	"github.com/Wei-Shaw/sub2api/internal/util/responseheaders"
)

var errGeminiModelsUpstreamStatus = errors.New("upstream model list returned non-2xx status")

func (s *GeminiMessagesCompatService) DeclaredModelIDs(ctx context.Context, groupID *int64) ([]string, error) {
	ctx = ensureSimpleGroupRoutingPolicy(ctx, s.cfg, s.settingService, groupID)
	ctx = withSimpleGroupModelScope(ctx)
	accounts, err := s.listSchedulableAccountsOnce(ctx, groupID, PlatformGemini, true)
	if err != nil {
		return nil, fmt.Errorf("query accounts failed: %w", err)
	}
	seen := make(map[string]struct{})
	for i := range accounts {
		if accounts[i].Platform != PlatformGemini {
			continue
		}
		mapping := accounts[i].GetModelMapping()
		if len(mapping) == 0 {
			return nil, nil
		}
		for model := range mapping {
			seen[model] = struct{}{}
		}
	}
	models := make([]string, 0, len(seen))
	for model := range seen {
		models = append(models, model)
	}
	sort.Strings(models)
	return models, nil
}

func DeclaredModelsCover(declared []string, model string) bool {
	normalized := normalizeRequestedModelForLookup(PlatformGemini, model)
	for _, pattern := range declared {
		if matchWildcard(pattern, model) || matchWildcard(pattern, normalized) {
			return true
		}
	}
	return false
}

func (s *GeminiMessagesCompatService) SelectAccountForModelsEndpoints(ctx context.Context, groupID *int64) (*Account, error) {
	ctx = ensureSimpleGroupRoutingPolicy(ctx, s.cfg, s.settingService, groupID)
	result, err := selectSimpleGroupResult(ctx, s.accountRepo, nil, func(poolCtx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
		account, err := s.selectAccountForModelsEndpointsInGroupPool(poolCtx, groupID, excluded)
		if err != nil {
			return nil, err
		}
		return &AccountSelectionResult{Account: account, Acquired: true}, nil
	}, nil)
	if err != nil {
		return nil, err
	}
	return result.Account, nil
}

func (s *GeminiMessagesCompatService) selectAccountForModelsEndpointsInGroupPool(ctx context.Context, groupID *int64, excluded map[int64]struct{}) (*Account, error) {
	accounts, err := s.listSchedulableAccountsOnce(ctx, groupID, PlatformGemini, true)
	if err != nil {
		return nil, fmt.Errorf("query accounts failed: %w", err)
	}
	if len(accounts) == 0 {
		return nil, fmt.Errorf("%w: no available Gemini accounts", ErrNoAvailableAccounts)
	}

	var selected *Account
	for i := range accounts {
		acc := &accounts[i]
		if _, skip := excluded[acc.ID]; skip {
			continue
		}
		if selected == nil {
			selected = acc
			continue
		}

		r1, r2 := modelsEndpointAccountRank(acc), modelsEndpointAccountRank(selected)
		if r1 < r2 {
			selected = acc
			continue
		}
		if r1 > r2 {
			continue
		}

		if acc.Priority < selected.Priority {
			selected = acc
		} else if acc.Priority == selected.Priority {
			switch {
			case acc.LastUsedAt == nil && selected.LastUsedAt != nil:
				selected = acc
			case acc.LastUsedAt != nil && selected.LastUsedAt == nil:
			case acc.LastUsedAt == nil && selected.LastUsedAt == nil:
				if acc.Type == AccountTypeOAuth && selected.Type != AccountTypeOAuth {
					selected = acc
				}
			default:
				if acc.LastUsedAt.Before(*selected.LastUsedAt) {
					selected = acc
				}
			}
		}
	}

	if selected == nil {
		return nil, fmt.Errorf("%w: no available Gemini accounts", ErrNoAvailableAccounts)
	}
	return s.schedulerSnapshot.hydrateSelectedAccount(ctx, groupID, selected)
}

func modelsEndpointAccountRank(a *Account) int {
	if a == nil {
		return 999
	}
	switch a.Type {
	case AccountTypeAPIKey:
		if strings.TrimSpace(a.GetCredential("api_key")) != "" {
			return 0
		}
		return 9
	case AccountTypeOAuth:
		if strings.TrimSpace(a.GetCredential("project_id")) == "" {
			return 1
		}
		if strings.TrimSpace(a.GetCredential("oauth_type")) == "ai_studio" {
			return 2
		}
		return 3
	case AccountTypeServiceAccount:
		if a.IsVertexAPIKey() {
			return 12
		}
		return 11
	default:
		return 10
	}
}

func (s *GeminiMessagesCompatService) ForwardListModels(ctx context.Context, account *Account) (*UpstreamHTTPResult, error) {
	if account == nil {
		return nil, errors.New("account is nil")
	}
	if !account.IsVertexServiceAccount() {
		return s.forwardGeminiModelsGET(ctx, account, "/v1beta/models")
	}
	if account.IsVertexAPIKey() {
		return geminiModelsJSONResult(http.StatusOK, gemini.FallbackModelsList())
	}

	modelIDs, failure, err := s.listVertexGeminiModels(ctx, account, account.VertexLocation(""))
	if err != nil {
		return nil, err
	}
	if failure != nil {
		return failure, nil
	}
	models := make([]gemini.Model, 0, len(modelIDs))
	for _, modelID := range modelIDs {
		models = append(models, gemini.FallbackModel(modelID))
	}
	return geminiModelsJSONResult(http.StatusOK, gemini.ModelsListResponse{Models: models})
}

func (s *GeminiMessagesCompatService) ForwardGetModel(ctx context.Context, account *Account, model string) (*UpstreamHTTPResult, error) {
	if account == nil {
		return nil, errors.New("account is nil")
	}
	if !account.IsVertexServiceAccount() {
		return s.forwardGeminiModelsGET(ctx, account, "/v1beta/models/"+model)
	}
	if account.IsVertexAPIKey() {
		return geminiModelsJSONResult(http.StatusOK, gemini.FallbackModel(model))
	}

	location := account.VertexLocation(model)
	if isVertexMultiRegion(location) {
		location = vertexGlobalLocation
	}
	modelIDs, failure, err := s.listVertexGeminiModels(ctx, account, location)
	if err != nil {
		return nil, err
	}
	if failure != nil {
		return failure, nil
	}
	if slices.Contains(modelIDs, model) {
		return geminiModelsJSONResult(http.StatusOK, gemini.FallbackModel(model))
	}
	return geminiModelsJSONResult(http.StatusNotFound, map[string]any{
		"error": map[string]any{
			"code":    http.StatusNotFound,
			"message": fmt.Sprintf("models/%s is not found", model),
			"status":  googleapi.HTTPStatusToGoogleStatus(http.StatusNotFound),
		},
	})
}

func (s *GeminiMessagesCompatService) forwardGeminiModelsGET(ctx context.Context, account *Account, path string) (*UpstreamHTTPResult, error) {
	sanitizedPath, ok := sanitizedUpstreamPathSuffix(path)
	if !ok || sanitizedPath == "" {
		return nil, errors.New("invalid path")
	}

	baseURL := account.GetGeminiBaseURL(geminicli.AIStudioBaseURL)
	normalizedBaseURL, err := s.validateUpstreamBaseURL(baseURL)
	if err != nil {
		return nil, err
	}
	fullURL := strings.TrimRight(normalizedBaseURL, "/") + sanitizedPath

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, err
	}

	switch account.Type {
	case AccountTypeAPIKey:
		apiKey := strings.TrimSpace(account.GetCredential("api_key"))
		if apiKey == "" {
			return nil, errors.New("gemini api_key not configured")
		}
		req.Header.Set("x-goog-api-key", apiKey)
	case AccountTypeOAuth:
		if s.tokenProvider == nil {
			return nil, errors.New("gemini token provider not configured")
		}
		accessToken, err := s.tokenProvider.GetAccessToken(ctx, account)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+accessToken)
	default:
		return nil, fmt.Errorf("unsupported account type: %s", account.Type)
	}

	return s.doGeminiModelsGET(req, account)
}

func (s *GeminiMessagesCompatService) listVertexGeminiModels(ctx context.Context, account *Account, location string) (modelIDs []string, failure *UpstreamHTTPResult, err error) {
	if s.tokenProvider == nil {
		return nil, nil, errors.New("gemini token provider not configured")
	}
	accessToken, err := s.tokenProvider.GetAccessToken(ctx, account)
	if err != nil {
		return nil, nil, err
	}

	modelIDs, err = listVertexGeminiPublisherModels(location, func(_ int, listURL string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, listURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Authorization", "Bearer "+accessToken)

		res, err := s.doGeminiModelsGET(req, account)
		if err != nil {
			return nil, err
		}
		if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
			failure = res
			return nil, errGeminiModelsUpstreamStatus
		}
		return res.Body, nil
	})
	if failure != nil {
		return nil, failure, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return modelIDs, nil, nil
}

func (s *GeminiMessagesCompatService) doGeminiModelsGET(req *http.Request, account *Account) (*UpstreamHTTPResult, error) {
	var proxyURL string
	if account.ProxyID != nil && account.Proxy != nil {
		proxyURL = account.Proxy.URL()
	}

	resp, err := s.httpUpstream.Do(req, proxyURL, account.ID, account.Concurrency)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	bodyLimit := resolveModelsListReadLimit(s.cfg)
	body, _ := io.ReadAll(io.LimitReader(resp.Body, bodyLimit+1))
	if int64(len(body)) > bodyLimit {
		return nil, fmt.Errorf("upstream model list response exceeds %d bytes", bodyLimit)
	}
	wwwAuthenticate := resp.Header.Get("Www-Authenticate")
	filteredHeaders := responseheaders.FilterHeaders(resp.Header, s.responseHeaderFilter)
	if wwwAuthenticate != "" {
		filteredHeaders.Set("Www-Authenticate", wwwAuthenticate)
	}
	return &UpstreamHTTPResult{
		StatusCode: resp.StatusCode,
		Headers:    filteredHeaders,
		Body:       body,
	}, nil
}

func geminiModelsJSONResult(status int, payload any) (*UpstreamHTTPResult, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return &UpstreamHTTPResult{
		StatusCode: status,
		Headers:    http.Header{"Content-Type": []string{"application/json; charset=utf-8"}},
		Body:       body,
	}, nil
}
