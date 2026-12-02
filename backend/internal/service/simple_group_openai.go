package service

import (
	"context"
	"fmt"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

func selectSimpleOpenAIResult(ctx context.Context, repo AccountRepository, excluded map[int64]struct{}, selectOnce func(context.Context, map[int64]struct{}) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error), commit func(context.Context, *AccountSelectionResult) bool) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	decisions := make(map[*AccountSelectionResult]OpenAIAccountScheduleDecision)
	var lastDecision OpenAIAccountScheduleDecision
	selection, err := selectSimpleGroupResult(ctx, repo, excluded, func(poolCtx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
		result, decision, err := selectOnce(poolCtx, excluded)
		lastDecision = decision
		if result != nil {
			decisions[result] = decision
		}
		return result, err
	}, commit)
	if decision, ok := decisions[selection]; ok {
		return selection, decision, err
	}
	return selection, lastDecision, err
}

func openAISelectionProbeBudgetForContext(ctx context.Context) *openAISelectionProbeBudget {
	if state, ok := ctx.Value(simpleGroupSelectionStateKey{}).(*simpleGroupSelectionState); ok {
		if state.openAIBudget == nil {
			state.openAIBudget = newOpenAISelectionProbeBudget()
		}
		return state.openAIBudget
	}
	return newOpenAISelectionProbeBudget()
}

func (s *OpenAIGatewayService) withSimpleGroupPreviousResponse(ctx context.Context, groupID *int64, responseID string, canMove bool) (context.Context, error) {
	if _, simple := simpleGroupRouting(ctx); !simple || responseID == "" || canMove {
		return ctx, nil
	}
	if bound, _ := ctx.Value(simpleGroupBoundAccountKey{}).(int64); bound > 0 {
		return ctx, nil
	}
	store := s.getOpenAIWSStateStore()
	if store == nil {
		return ctx, nil
	}
	accountID, err := store.GetResponseAccount(ctx, derefGroupID(groupID), responseID)
	if err != nil {
		return ctx, err
	}
	if accountID > 0 {
		ctx = context.WithValue(ctx, simpleGroupBoundAccountKey{}, accountID)
	}
	return ctx, nil
}

func (s *OpenAIGatewayService) WithSimpleGroupRoutingTurn(ctx context.Context, groupID *int64, account *Account) (context.Context, error) {
	if s == nil || s.cfg == nil || s.cfg.RunMode != config.RunModeSimple {
		return ctx, nil
	}
	policy := s.settingService.GetSimpleModeGroupRoutingPolicy(ctx)
	policy.Simple = true
	snapshot := simpleGroupRoutingSnapshot{policy: policy, groupID: derefGroupID(groupID)}
	ctx = context.WithValue(ctx, simpleGroupRoutingContextKey{}, snapshot)
	if account == nil {
		return ctx, fmt.Errorf("connection has no account")
	}
	fresh, err := s.accountRepo.GetByID(ctx, account.ID)
	if err != nil {
		return ctx, err
	}
	pool := SimpleGroupPoolPrimary
	if !accountInSimplePrimaryGroup(fresh, snapshot.groupID) {
		pool = SimpleGroupPoolFallback
	}
	ctx = WithSimpleGroupPool(ctx, pool)
	if !SimpleGroupAccountAllowed(ctx, fresh) {
		return ctx, fmt.Errorf("connection account no longer belongs to the allowed group; reconnect required")
	}
	return ctx, nil
}
