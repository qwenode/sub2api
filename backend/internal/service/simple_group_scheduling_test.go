//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	gocache "github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/require"
)

func simpleGroupTestContext(groupID int64, fallback bool) context.Context {
	return context.WithValue(context.Background(), simpleGroupRoutingContextKey{}, simpleGroupRoutingSnapshot{
		groupID: groupID, policy: SimpleModeGroupRoutingPolicy{Simple: true, CrossGroupFallbackEnabled: fallback},
	})
}

func TestSimpleGroupPoolMembership(t *testing.T) {
	accounts := []Account{
		{ID: 1, GroupIDs: []int64{10}},
		{ID: 2, AccountGroups: []AccountGroup{{GroupID: 20}}},
		{ID: 3},
		{ID: 4, GroupIDs: []int64{20}, AccountGroups: []AccountGroup{{GroupID: 10}}},
	}
	ids := func(accounts []Account) []int64 {
		result := make([]int64, 0, len(accounts))
		for _, account := range accounts {
			result = append(result, account.ID)
		}
		return result
	}
	ctx := simpleGroupTestContext(10, true)
	require.Equal(t, []int64{1, 4}, ids(filterSimpleGroupPool(ctx, accounts)))
	require.Equal(t, []int64{2, 3}, ids(filterSimpleGroupPool(WithSimpleGroupPool(ctx, SimpleGroupPoolFallback), accounts)))
	require.Len(t, filterSimpleGroupPool(withSimpleGroupModelScope(ctx), accounts), 4)
	require.Empty(t, filterSimpleGroupPool(WithSimpleGroupPool(simpleGroupTestContext(10, false), SimpleGroupPoolFallback), accounts))
	require.Equal(t, []int64{3}, ids(filterSimpleGroupPool(simpleGroupTestContext(0, false), accounts)))
	require.False(t, SimpleGroupAccountAllowed(ctx, nil))
	require.False(t, SimpleGroupAccountAllowed(ctx, &Account{}))
	require.Len(t, filterSimpleGroupPool(context.Background(), accounts), 4)
}

func TestSimpleGroupPoolPreservesSourceAndRelationOrder(t *testing.T) {
	accounts := []Account{
		{ID: 1, Priority: 1, AccountGroups: []AccountGroup{{GroupID: 10, Priority: 5}}},
		{ID: 2, Priority: 2, AccountGroups: []AccountGroup{{GroupID: 10, Priority: 1}}},
		{ID: 3, Priority: 1, AccountGroups: []AccountGroup{{GroupID: 10, Priority: 1}}},
	}
	result := filterSimpleGroupPool(simpleGroupTestContext(10, false), accounts)
	require.Equal(t, int64(3), result[0].ID)
	require.Equal(t, int64(2), result[1].ID)
	result[0].Priority = 100
	require.Equal(t, int64(1), accounts[0].ID)
	require.Equal(t, 1, accounts[2].Priority)
	require.Equal(t, 5, accounts[0].AccountGroups[0].Priority)
}

func TestSimpleGroupSnapshotFiltersCacheAndFallback(t *testing.T) {
	for _, hit := range []bool{false, true} {
		t.Run(map[bool]string{false: "database", true: "cache"}[hit], func(t *testing.T) {
			accounts := []Account{
				{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
				{ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}},
			}
			cache := &transientExpirySnapshotCache{hit: hit, accounts: []*Account{&accounts[0], &accounts[1]}}
			repo := &transientExpiryAccountRepo{accounts: accounts}
			cfg := &config.Config{RunMode: config.RunModeSimple}
			cfg.Gateway.Scheduling.DbFallbackEnabled = true
			svc := NewSchedulerSnapshotService(cache, nil, repo, nil, cfg)
			groupID := int64(10)
			ctx := simpleGroupTestContext(groupID, true)
			primary, _, err := svc.ListSchedulableAccounts(ctx, &groupID, PlatformOpenAI, false)
			require.NoError(t, err)
			require.Len(t, primary, 1)
			require.Equal(t, int64(1), primary[0].ID)
			external, _, err := svc.ListSchedulableAccounts(WithSimpleGroupPool(ctx, SimpleGroupPoolFallback), &groupID, PlatformOpenAI, false)
			require.NoError(t, err)
			require.Len(t, external, 1)
			require.Equal(t, int64(2), external[0].ID)
			require.Len(t, cache.accounts, 2)
		})
	}
}

func TestSimpleGroupListsWithoutSnapshot(t *testing.T) {
	accounts := []Account{
		{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
		{ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}},
		{ID: 3, Platform: PlatformGemini, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
		{ID: 4, Platform: PlatformGemini, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}},
	}
	repo := newGroupAwareMockRepo(accounts)
	cfg := &config.Config{RunMode: config.RunModeSimple}
	gateway := &GatewayService{accountRepo: repo, cfg: cfg}
	openai := &OpenAIGatewayService{accountRepo: repo, cfg: cfg}
	gemini := &GeminiMessagesCompatService{accountRepo: repo, cfg: cfg}
	groupID := int64(10)
	for _, pool := range []SimpleGroupPool{SimpleGroupPoolPrimary, SimpleGroupPoolFallback} {
		ctx := WithSimpleGroupPool(simpleGroupTestContext(groupID, true), pool)
		want := int64(1)
		if pool == SimpleGroupPoolFallback {
			want = 2
		}
		ga, _, err := gateway.listSchedulableAccounts(ctx, &groupID, PlatformOpenAI, true)
		require.NoError(t, err)
		require.Len(t, ga, 1)
		require.Equal(t, want, ga[0].ID)
		oa, err := openai.listSchedulableAccounts(ctx, &groupID, PlatformOpenAI)
		require.NoError(t, err)
		require.Len(t, oa, 1)
		require.Equal(t, want, oa[0].ID)
		gm, err := gemini.listSchedulableAccountsOnce(ctx, &groupID, PlatformGemini, true)
		require.NoError(t, err)
		require.Len(t, gm, 1)
		require.Equal(t, want+2, gm[0].ID)
	}
}

func TestSimpleGroupModelsCacheSeparatesPolicy(t *testing.T) {
	accounts := []Account{
		{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}, Credentials: map[string]any{"model_mapping": map[string]any{"model-a": "model-a"}}},
		{ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}, Credentials: map[string]any{"model_mapping": map[string]any{"model-b": "model-b"}}},
	}
	svc := &GatewayService{accountRepo: &simpleGroupTestRepo{groupAwareMockAccountRepo: newGroupAwareMockRepo(accounts)}, cfg: &config.Config{RunMode: config.RunModeSimple}, modelsListCache: gocache.New(time.Minute, time.Minute), modelsListCacheTTL: time.Minute}
	groupID := int64(10)
	require.Equal(t, []string{"model-a"}, svc.GetAvailableModels(simpleGroupTestContext(groupID, false), &groupID, PlatformOpenAI))
	require.Equal(t, []string{"model-a", "model-b"}, svc.GetAvailableModels(simpleGroupTestContext(groupID, true), &groupID, PlatformOpenAI))
	require.Equal(t, []string{"model-a"}, svc.GetAvailableModels(simpleGroupTestContext(groupID, false), &groupID, PlatformOpenAI))
	svc.InvalidateAvailableModelsCache(&groupID, PlatformOpenAI)
	require.Empty(t, svc.modelsListCache.Items())
}

func TestSimpleGroupMixedPoolRetainsPlatformOptIn(t *testing.T) {
	accounts := []Account{
		{ID: 1, Platform: PlatformGemini, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
		{ID: 2, Platform: PlatformAntigravity, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}, Extra: map[string]any{"mixed_scheduling": true}},
		{ID: 3, Platform: PlatformAntigravity, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
		{ID: 4, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
		{ID: 5, Platform: PlatformAntigravity, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}, Extra: map[string]any{"mixed_scheduling": true}},
	}
	svc := &GatewayService{accountRepo: newGroupAwareMockRepo(accounts), cfg: &config.Config{RunMode: config.RunModeSimple}}
	groupID := int64(10)
	ctx := simpleGroupTestContext(groupID, true)
	primary, mixed, err := svc.listSchedulableAccounts(ctx, &groupID, PlatformGemini, false)
	require.NoError(t, err)
	require.True(t, mixed)
	require.Len(t, primary, 2)
	require.Equal(t, int64(1), primary[0].ID)
	require.Equal(t, int64(2), primary[1].ID)
	external, _, err := svc.listSchedulableAccounts(WithSimpleGroupPool(ctx, SimpleGroupPoolFallback), &groupID, PlatformGemini, false)
	require.NoError(t, err)
	require.Len(t, external, 1)
	require.Equal(t, int64(5), external[0].ID)
}
