package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

const AccountExtraOpenAIImageSizeTiers = "openai_image_size_tiers"

const openAIImageSizeTierUnsupportedReason = "image_size_tier_unsupported"

var openAIImageSizeTierOrder = []string{ImageBillingSize1K, ImageBillingSize2K, ImageBillingSize4K}

var openAIImageSizeTestSizes = map[string]string{
	ImageBillingSize1K: "1024x1024",
	ImageBillingSize2K: "1536x1024",
	ImageBillingSize4K: "3840x2160",
}

func (a *Account) OpenAIImageSizeTiers() []string {
	if a == nil || a.Extra == nil {
		return nil
	}
	var values []string
	switch raw := a.Extra[AccountExtraOpenAIImageSizeTiers].(type) {
	case []any:
		for _, item := range raw {
			if value, ok := item.(string); ok {
				values = append(values, value)
			}
		}
	case []string:
		values = raw
	}
	tiers := make([]string, 0, len(openAIImageSizeTierOrder))
	for _, tier := range openAIImageSizeTierOrder {
		for _, value := range values {
			if strings.EqualFold(strings.TrimSpace(value), tier) {
				tiers = append(tiers, tier)
				break
			}
		}
	}
	if len(tiers) == 0 || len(tiers) == len(openAIImageSizeTierOrder) {
		return nil
	}
	return tiers
}

func (a *Account) SupportsOpenAIImageSizeTier(tier string) bool {
	tiers := a.OpenAIImageSizeTiers()
	return tiers == nil || slices.Contains(tiers, tier)
}

func (a *Account) OpenAIImageTestSize() string {
	tiers := a.OpenAIImageSizeTiers()
	if len(tiers) == 0 {
		return ""
	}
	return openAIImageSizeTestSizes[tiers[0]]
}

type openAIImageSizeRoutingCtxKey struct{}

type openAIImageSizePassCtxKey struct{}

func WithOpenAIImageSizeRouting(ctx context.Context, size string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, openAIImageSizeRoutingCtxKey{}, strings.TrimSpace(size))
}

func openAIImageSizeRoutingFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	size, ok := ctx.Value(openAIImageSizeRoutingCtxKey{}).(string)
	return size, ok
}

type openAIImageSizeStickyAccountsCtxKey struct{}

func withOpenAIImageSizeStickyAccount(ctx context.Context, accountID int64) context.Context {
	if ctx == nil || accountID <= 0 {
		return ctx
	}
	if pass, _ := ctx.Value(openAIImageSizePassCtxKey{}).(*openAIImageSizePass); pass == nil || pass.tier != "" {
		return ctx
	}
	prev, _ := ctx.Value(openAIImageSizeStickyAccountsCtxKey{}).([]int64)
	if slices.Contains(prev, accountID) {
		return ctx
	}
	ids := make([]int64, len(prev), len(prev)+1)
	copy(ids, prev)
	return context.WithValue(ctx, openAIImageSizeStickyAccountsCtxKey{}, append(ids, accountID))
}

func isOpenAIImageSizeStickyAccount(ctx context.Context, account *Account) bool {
	if ctx == nil || account == nil {
		return false
	}
	ids, _ := ctx.Value(openAIImageSizeStickyAccountsCtxKey{}).([]int64)
	return slices.Contains(ids, account.ID)
}

type openAIImageSizePass struct {
	tier      string
	rank      int
	queuedIDs map[int64]struct{}
	nextRank  atomic.Int32
}

func (p *openAIImageSizePass) noteLaterRank(rank int) {
	for {
		current := p.nextRank.Load()
		if int32(rank) >= current || p.nextRank.CompareAndSwap(current, int32(rank)) {
			return
		}
	}
}

const openAIImageSizePreferenceRanks = 4

func openAIImageSizePreferenceRank(tiers []string) int {
	switch {
	case tiers == nil:
		return 0
	case slices.Contains(tiers, ImageBillingSize4K):
		return 1
	case slices.Contains(tiers, ImageBillingSize2K):
		return 2
	default:
		return 3
	}
}

func openAIImageSizeVetoReason(ctx context.Context, account *Account) (bool, string) {
	if ctx == nil || account == nil {
		return false, ""
	}
	pass, _ := ctx.Value(openAIImageSizePassCtxKey{}).(*openAIImageSizePass)
	if pass == nil {
		return false, ""
	}
	tiers := account.OpenAIImageSizeTiers()
	if pass.tier != "" {
		if tiers == nil || slices.Contains(tiers, pass.tier) {
			return false, ""
		}
		return true, openAIImageSizeTierUnsupportedReason
	}
	if _, queued := pass.queuedIDs[account.ID]; queued {
		return true, openAIImageSizeTierUnsupportedReason
	}
	if isOpenAIImageSizeStickyAccount(ctx, account) {
		return false, ""
	}
	rank := openAIImageSizePreferenceRank(tiers)
	if rank == pass.rank {
		return false, ""
	}
	if rank > pass.rank {
		pass.noteLaterRank(rank)
	}
	return true, openAIImageSizeTierUnsupportedReason
}

func openAIImageSizeRoutingUsesPreference(ctx context.Context) bool {
	size, ok := openAIImageSizeRoutingFromContext(ctx)
	if !ok {
		return false
	}
	_, explicit := ClassifyImageBillingTier(size)
	return !explicit
}

func openAIImageSizeSpilloverPass(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	pass, _ := ctx.Value(openAIImageSizePassCtxKey{}).(*openAIImageSizePass)
	return pass != nil && len(pass.queuedIDs) > 0
}

func (s *OpenAIGatewayService) bindOpenAIImageSizeSpilloverAccount(ctx context.Context, groupID *int64, sessionHash string, initialAccountID int64, selection *AccountSelectionResult) {
	if simpleGroupProbe(ctx) {
		return
	}
	if strings.TrimSpace(sessionHash) == "" || selection == nil || selection.Account == nil || selection.Account.ID <= 0 {
		return
	}
	if selection.ProfitGateActive() || preserveOpenAIGuardianParentBinding(ctx, sessionHash) {
		return
	}
	if initialAccountID > 0 {
		if current, err := s.getStickySessionAccountID(ctx, groupID, sessionHash); err == nil && current == initialAccountID {
			return
		}
	}
	_ = s.BindStickySession(ctx, groupID, sessionHash, selection.Account.ID)
}

type openAIAccountSelectFunc func(ctx context.Context) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error)

func selectOpenAIAccountByImageSizePasses(ctx context.Context, selectFn openAIAccountSelectFunc) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	size, ok := openAIImageSizeRoutingFromContext(ctx)
	if !ok {
		return selectFn(ctx)
	}
	if tier, explicit := ClassifyImageBillingTier(size); explicit {
		return selectFn(context.WithValue(ctx, openAIImageSizePassCtxKey{}, &openAIImageSizePass{tier: tier}))
	}
	start := time.Now()
	var (
		waiting         *AccountSelectionResult
		waitingDecision OpenAIAccountScheduleDecision
		lastDecision    OpenAIAccountScheduleDecision
		lastErr         error
	)
	queuedIDs := make(map[int64]struct{})
	finish := func(selection *AccountSelectionResult, decision OpenAIAccountScheduleDecision, err error) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
		decision.LatencyMs = time.Since(start).Milliseconds()
		return selection, decision, err
	}
	for rank := 0; rank < openAIImageSizePreferenceRanks; {
		pass := &openAIImageSizePass{rank: rank, queuedIDs: queuedIDs}
		pass.nextRank.Store(openAIImageSizePreferenceRanks)
		selection, decision, err := selectFn(context.WithValue(ctx, openAIImageSizePassCtxKey{}, pass))
		switch {
		case err == nil && selection != nil && selection.Account != nil:
			if selection.Acquired || selection.WaitPlan == nil {
				return finish(selection, decision, nil)
			}
			if waiting == nil {
				waiting, waitingDecision = selection, decision
			}
			queuedIDs[selection.Account.ID] = struct{}{}
		case err != nil && !errors.Is(err, ErrNoAvailableAccounts) && !errors.Is(err, ErrNoAvailableCompactAccounts):
			if waiting != nil {
				return finish(waiting, waitingDecision, nil)
			}
			return finish(selection, decision, err)
		default:
			lastDecision, lastErr = decision, err
		}
		rank = int(pass.nextRank.Load())
	}
	if waiting != nil {
		return finish(waiting, waitingDecision, nil)
	}
	return finish(nil, lastDecision, lastErr)
}

func (s *OpenAIGatewayService) OpenAIImageSizeTierUnsupported(
	ctx context.Context,
	groupID *int64,
	requestedModel string,
	size string,
	requiredCapability OpenAIEndpointCapability,
	requiredImageCapability OpenAIImagesCapability,
) (string, bool) {
	tier, ok := ClassifyImageBillingTier(size)
	if !ok || s == nil || s.accountRepo == nil {
		return "", false
	}
	requestedModel = strings.TrimSpace(requestedModel)
	queryGroupID := groupID
	includeGrouped := false
	ctx = withSimpleGroupModelScope(ensureSimpleGroupRoutingPolicy(ctx, s.cfg, s.settingService, groupID))
	if _, simple := simpleGroupRouting(ctx); simple {
		queryGroupID = nil
		includeGrouped = true
	}
	accounts, err := s.accountRepo.ListModelAvailabilityCandidates(ctx, queryGroupID, []string{PlatformOpenAI}, includeGrouped)
	if err != nil {
		return "", false
	}
	hasModelSupport := false
	accounts = filterSimpleGroupPool(ctx, accounts)
	for i := range accounts {
		if requestedModel != "" && !accounts[i].IsModelSupported(requestedModel) {
			continue
		}
		if !accountSupportsOpenAICapabilities(&accounts[i], requiredCapability, requiredImageCapability) {
			continue
		}
		hasModelSupport = true
		if accounts[i].SupportsOpenAIImageSizeTier(tier) {
			return "", false
		}
	}
	return tier, hasModelSupport
}

func OpenAIImageSizeTierUnsupportedMessage(size string, tier string) string {
	return fmt.Sprintf("Image size %q (%s tier) is not supported by any account in this group", strings.TrimSpace(size), tier)
}

func OpenAIResponsesImageRequestSize(body []byte) string {
	cfg, _ := resolveOpenAIResponsesImageBillingConfigDetailedFromBody(body, "")
	return cfg.InputSize
}
