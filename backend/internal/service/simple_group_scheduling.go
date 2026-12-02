package service

import (
	"context"
	"sort"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

type simpleGroupRoutingContextKey struct{}

type SimpleGroupPool string

const (
	SimpleGroupPoolPrimary  SimpleGroupPool = "primary"
	SimpleGroupPoolFallback SimpleGroupPool = "fallback"
	simpleGroupPoolAll      SimpleGroupPool = "all"
)

type simpleGroupPoolContextKey struct{}
type simpleGroupBoundAccountKey struct{}

type simpleGroupRoutingSnapshot struct {
	policy  SimpleModeGroupRoutingPolicy
	groupID int64
}

func ensureSimpleGroupRoutingPolicy(ctx context.Context, cfg *config.Config, settings *SettingService, groupID *int64) context.Context {
	if _, ok := ctx.Value(simpleGroupRoutingContextKey{}).(simpleGroupRoutingSnapshot); ok {
		return ctx
	}
	if cfg == nil || cfg.RunMode != config.RunModeSimple {
		return ctx
	}
	policy := settings.GetSimpleModeGroupRoutingPolicy(ctx)
	policy.Simple = true
	if cfg.SimpleModeGroupIsolationEnabled() {
		policy.CrossGroupFallbackEnabled = false
	}
	return context.WithValue(ctx, simpleGroupRoutingContextKey{}, simpleGroupRoutingSnapshot{policy: policy, groupID: derefGroupID(groupID)})
}

func simpleGroupRouting(ctx context.Context) (simpleGroupRoutingSnapshot, bool) {
	snapshot, ok := ctx.Value(simpleGroupRoutingContextKey{}).(simpleGroupRoutingSnapshot)
	return snapshot, ok && snapshot.policy.Simple
}

func WithSimpleGroupPool(ctx context.Context, pool SimpleGroupPool) context.Context {
	return context.WithValue(ctx, simpleGroupPoolContextKey{}, pool)
}

func simpleGroupPool(ctx context.Context) SimpleGroupPool {
	pool, _ := ctx.Value(simpleGroupPoolContextKey{}).(SimpleGroupPool)
	return pool
}

func withSimpleGroupModelScope(ctx context.Context) context.Context {
	if snapshot, simple := simpleGroupRouting(ctx); simple && snapshot.policy.CrossGroupFallbackEnabled && simpleGroupPool(ctx) == "" {
		return WithSimpleGroupPool(ctx, simpleGroupPoolAll)
	}
	return ctx
}

func accountInSimplePrimaryGroup(account *Account, groupID int64) bool {
	if account == nil {
		return false
	}
	if groupID == 0 {
		return len(account.GroupIDs) == 0 && len(account.AccountGroups) == 0
	}
	for _, id := range account.GroupIDs {
		if id == groupID {
			return true
		}
	}
	for _, relation := range account.AccountGroups {
		if relation.GroupID == groupID {
			return true
		}
	}
	return false
}

func SimpleGroupAccountAllowed(ctx context.Context, account *Account) bool {
	snapshot, simple := simpleGroupRouting(ctx)
	if !simple {
		return account != nil
	}
	if account == nil {
		return false
	}
	primary := accountInSimplePrimaryGroup(account, snapshot.groupID)
	if bound, _ := ctx.Value(simpleGroupBoundAccountKey{}).(int64); bound > 0 && account.ID != bound {
		return false
	}
	switch simpleGroupPool(ctx) {
	case SimpleGroupPoolFallback:
		return snapshot.policy.CrossGroupFallbackEnabled && !primary
	case simpleGroupPoolAll:
		return primary || snapshot.policy.CrossGroupFallbackEnabled
	default:
		return primary
	}
}

func filterSimpleGroupPool(ctx context.Context, accounts []Account) []Account {
	snapshot, simple := simpleGroupRouting(ctx)
	if !simple {
		return accounts
	}
	filtered := make([]Account, 0, len(accounts))
	for i := range accounts {
		if SimpleGroupAccountAllowed(ctx, &accounts[i]) {
			filtered = append(filtered, accounts[i])
		}
	}
	if simpleGroupPool(ctx) != SimpleGroupPoolFallback && snapshot.groupID > 0 {
		priority := func(account Account) int {
			for _, relation := range account.AccountGroups {
				if relation.GroupID == snapshot.groupID {
					return relation.Priority
				}
			}
			return 0
		}
		sort.SliceStable(filtered, func(i, j int) bool {
			left, right := priority(filtered[i]), priority(filtered[j])
			if left != right {
				return left < right
			}
			return filtered[i].Priority < filtered[j].Priority
		})
	}
	return filtered
}
