package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

type simpleGroupSelectionStateKey struct{}
type simpleGroupSelectionCommitKey struct{}

type simpleGroupSelectionState struct {
	fallbackErr  error
	commitErr    error
	openAIBudget *openAISelectionProbeBudget
}

type simpleGroupRequestRejected struct{ error }

func (e simpleGroupRequestRejected) Unwrap() error { return e.error }

func simpleGroupProbe(ctx context.Context) bool {
	_, simple := simpleGroupRouting(ctx)
	commit, _ := ctx.Value(simpleGroupSelectionCommitKey{}).(bool)
	state, _ := ctx.Value(simpleGroupSelectionStateKey{}).(*simpleGroupSelectionState)
	return simple && simpleGroupPool(ctx) != "" && state != nil && !commit
}

func recordSimpleGroupSelectionError(ctx context.Context, err error) {
	state, _ := ctx.Value(simpleGroupSelectionStateKey{}).(*simpleGroupSelectionState)
	if state == nil || err == nil || errors.Is(err, ErrStickySessionNotFound) || errors.Is(err, ErrAccountNotFound) {
		return
	}
	if commit, _ := ctx.Value(simpleGroupSelectionCommitKey{}).(bool); commit {
		if state.commitErr == nil {
			state.commitErr = err
		}
	} else if state.fallbackErr == nil {
		state.fallbackErr = err
	}
}

func simpleGroupPoolExhausted(err error) bool {
	var rejected simpleGroupRequestRejected
	return !errors.As(err, &rejected) && (errors.Is(err, ErrNoAvailableAccounts) || errors.Is(err, ErrNoAvailableCompactAccounts))
}

func releaseSimpleGroupSelection(selection *AccountSelectionResult) {
	if selection != nil && selection.ReleaseFunc != nil {
		selection.ReleaseFunc()
		selection.ReleaseFunc = nil
	}
}

func refreshSimpleGroupSelection(ctx context.Context, repo AccountRepository, selection *AccountSelectionResult) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if repo == nil {
		return false, fmt.Errorf("account repository unavailable for group recheck")
	}
	if selection == nil || selection.Account == nil {
		return false, fmt.Errorf("simple group selection returned no account")
	}
	if state, _ := ctx.Value(simpleGroupSelectionStateKey{}).(*simpleGroupSelectionState); state != nil && state.openAIBudget != nil && !state.openAIBudget.recordRecheck() {
		return false, simpleGroupRequestRejected{fmt.Errorf("%w: selection probe budget exhausted", ErrNoAvailableAccounts)}
	}
	fresh, err := repo.GetByID(ctx, selection.Account.ID)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	if errors.Is(err, ErrAccountNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if fresh == nil || fresh.Platform != selection.Account.Platform || !fresh.IsSchedulable() || !SimpleGroupAccountAllowed(ctx, fresh) {
		return false, nil
	}
	selection.Account = fresh
	return true, nil
}

func selectSimpleGroupResult(
	ctx context.Context,
	repo AccountRepository,
	excludedIDs map[int64]struct{},
	selectOnce func(context.Context, map[int64]struct{}) (*AccountSelectionResult, error),
	commit func(context.Context, *AccountSelectionResult) bool,
) (result *AccountSelectionResult, err error) {
	snapshot, simple := simpleGroupRouting(ctx)
	if !simple || simpleGroupPool(ctx) != "" {
		return selectOnce(ctx, excludedIDs)
	}
	excluded := make(map[int64]struct{}, len(excludedIDs))
	for id := range excludedIDs {
		excluded[id] = struct{}{}
	}
	pools := []SimpleGroupPool{SimpleGroupPoolPrimary}
	if snapshot.policy.CrossGroupFallbackEnabled {
		pools = append(pools, SimpleGroupPoolFallback)
	}
	var waiting []*AccountSelectionResult
	defer func() {
		for _, selection := range waiting {
			if selection != result {
				releaseSimpleGroupSelection(selection)
			}
		}
	}()
	lastErr := ErrNoAvailableAccounts
	state := &simpleGroupSelectionState{}
	ctx = context.WithValue(ctx, simpleGroupSelectionStateKey{}, state)
	for _, pool := range pools {
		if budget := state.openAIBudget; budget != nil && budget.limited && (budget.acquires >= openAIAccountSelectionProbeLimit || budget.rechecks >= openAIAccountSelectionProbeLimit) {
			lastErr = simpleGroupRequestRejected{fmt.Errorf("%w: selection probe budget exhausted", ErrNoAvailableAccounts)}
			break
		}
		if pool == SimpleGroupPoolFallback && state.fallbackErr != nil {
			break
		}
		poolCtx := WithSimpleGroupPool(ctx, pool)
		for {
			if budget := state.openAIBudget; budget != nil && budget.limited && (budget.acquires >= openAIAccountSelectionProbeLimit || budget.rechecks >= openAIAccountSelectionProbeLimit) {
				break
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			selection, selectErr := selectOnce(poolCtx, excluded)
			if err := ctx.Err(); err != nil {
				releaseSimpleGroupSelection(selection)
				return nil, err
			}
			if selectErr != nil {
				releaseSimpleGroupSelection(selection)
				if !simpleGroupPoolExhausted(selectErr) {
					return nil, selectErr
				}
				lastErr = selectErr
				break
			}
			if selection == nil || selection.Account == nil {
				releaseSimpleGroupSelection(selection)
				if state.fallbackErr != nil {
					return nil, state.fallbackErr
				}
				return nil, ErrNoAvailableAccounts
			}
			id := selection.Account.ID
			if _, repeated := excluded[id]; repeated {
				releaseSimpleGroupSelection(selection)
				return nil, fmt.Errorf("simple group selector repeated excluded account %d", id)
			}
			excluded[id] = struct{}{}
			valid, err := refreshSimpleGroupSelection(poolCtx, repo, selection)
			if err != nil {
				releaseSimpleGroupSelection(selection)
				return nil, err
			}
			if !valid {
				releaseSimpleGroupSelection(selection)
				continue
			}
			selection.SimpleGroupPool = pool
			if !selection.Acquired && selection.WaitPlan != nil {
				waiting = append(waiting, selection)
				continue
			}
			if commit != nil && !commit(context.WithValue(poolCtx, simpleGroupSelectionCommitKey{}, true), selection) {
				releaseSimpleGroupSelection(selection)
				if state.commitErr != nil {
					return nil, state.commitErr
				}
				continue
			}
			slog.Debug("simple_group_account_selected", "account_id", id, "group_id", snapshot.groupID, "pool", pool)
			return selection, nil
		}
	}
	for _, selection := range waiting {
		poolCtx := WithSimpleGroupPool(ctx, selection.SimpleGroupPool)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		valid, err := refreshSimpleGroupSelection(poolCtx, repo, selection)
		if err != nil {
			return nil, err
		}
		if !valid {
			continue
		}
		if commit != nil && !commit(context.WithValue(poolCtx, simpleGroupSelectionCommitKey{}, true), selection) {
			if state.commitErr != nil {
				return nil, state.commitErr
			}
			continue
		}
		return selection, nil
	}
	if state.fallbackErr != nil && simpleGroupPoolExhausted(lastErr) {
		return nil, state.fallbackErr
	}
	return nil, lastErr
}

func selectionStickyAccountID(ctx context.Context, cache GatewayCache, groupID int64, sessionHash string) (int64, error) {
	accountID, err := cache.GetSessionAccountID(ctx, groupID, sessionHash)
	recordSimpleGroupSelectionError(ctx, err)
	return accountID, err
}

func (s *GatewayService) gatewayAccountMatchesSchedulingGroup(ctx context.Context, account *Account, groupID *int64) bool {
	ctx = ensureSimpleGroupRoutingPolicy(ctx, s.cfg, s.settingService, groupID)
	if _, simple := simpleGroupRouting(ctx); simple {
		return SimpleGroupAccountAllowed(ctx, account)
	}
	return s.isAccountInGroup(account, groupID)
}
