//go:build unit

package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

type simpleGroupTestRepo struct {
	*groupAwareMockAccountRepo
	getErr error
	fresh  map[int64]*Account
}

func (r *simpleGroupTestRepo) ListSchedulable(context.Context) ([]Account, error) {
	return r.allAccounts, nil
}

func (r *simpleGroupTestRepo) GetByID(ctx context.Context, id int64) (*Account, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	if fresh, ok := r.fresh[id]; ok {
		return fresh, nil
	}
	return r.groupAwareMockAccountRepo.GetByID(ctx, id)
}

func TestGatewaySimpleGroupImmediateAndWaitOrder(t *testing.T) {
	for _, loadBatch := range []bool{false, true} {
		for _, test := range []struct {
			name      string
			available map[int64]bool
			excluded  map[int64]struct{}
			want      int64
			acquired  bool
			pool      SimpleGroupPool
		}{
			{"primary", map[int64]bool{1: true, 2: true, 3: true}, nil, 1, true, SimpleGroupPoolPrimary},
			{"busy sticky", map[int64]bool{1: false, 2: true, 3: true}, nil, 2, true, SimpleGroupPoolPrimary},
			{"external", map[int64]bool{1: false, 2: false, 3: true}, nil, 3, true, SimpleGroupPoolFallback},
			{"wait primary", map[int64]bool{1: false, 2: false, 3: false}, nil, 1, false, SimpleGroupPoolPrimary},
			{"excluded primary", map[int64]bool{1: true, 2: true, 3: true}, map[int64]struct{}{1: {}, 2: {}}, 3, true, SimpleGroupPoolFallback},
		} {
			t.Run(fmt.Sprintf("%t/%s", loadBatch, test.name), func(t *testing.T) {
				accounts := []Account{
					{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, Priority: 1, Concurrency: 1, GroupIDs: []int64{10}},
					{ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, Priority: 2, Concurrency: 1, GroupIDs: []int64{10}},
					{ID: 3, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, Priority: 0, Concurrency: 1, GroupIDs: []int64{20}},
				}
				cache := &mockGatewayCacheForPlatform{sessionBindings: map[string]int64{"session": 1}}
				cfg := &config.Config{RunMode: config.RunModeSimple, Gateway: config.GatewayConfig{Scheduling: config.GatewaySchedulingConfig{LoadBatchEnabled: loadBatch, StickySessionMaxWaiting: 3, StickySessionWaitTimeout: time.Second, FallbackMaxWaiting: 3, FallbackWaitTimeout: time.Second}}}
				svc := &GatewayService{accountRepo: newGroupAwareMockRepo(accounts), cache: cache, cfg: cfg, concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{acquireResults: test.available})}
				ctx := context.WithValue(simpleGroupTestContext(10, true), ctxkey.ForcePlatform, PlatformOpenAI)
				groupID := int64(10)
				selection, err := svc.SelectAccountWithLoadAwareness(ctx, &groupID, "session", "", test.excluded, "", 0)
				require.NoError(t, err)
				require.Equal(t, test.want, selection.Account.ID)
				require.Equal(t, test.acquired, selection.Acquired)
				require.Equal(t, test.pool, selection.SimpleGroupPool)
				require.Equal(t, test.want, cache.sessionBindings["session"])
				releaseSimpleGroupSelection(selection)
			})
		}
	}
}

func TestSimpleGroupSelectionDoesNotRelaxErrors(t *testing.T) {
	for _, failure := range []error{errors.New("database unavailable"), context.Canceled, simpleGroupRequestRejected{fmt.Errorf("%w: channel rejected", ErrNoAvailableAccounts)}} {
		calls := 0
		selection, err := selectSimpleGroupResult(simpleGroupTestContext(10, true), nil, nil, func(ctx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
			calls++
			return nil, failure
		}, nil)
		require.ErrorIs(t, err, failure)
		require.Nil(t, selection)
		require.Equal(t, 1, calls)
	}
}

func TestSimpleGroupSelectionDatabaseFailureReleasesAndStops(t *testing.T) {
	account := Account{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}}
	repo := &simpleGroupTestRepo{groupAwareMockAccountRepo: newGroupAwareMockRepo([]Account{account}), getErr: errors.New("database unavailable")}
	calls, releases := 0, 0
	selection, err := selectSimpleGroupResult(simpleGroupTestContext(10, true), repo, nil, func(context.Context, map[int64]struct{}) (*AccountSelectionResult, error) {
		calls++
		return &AccountSelectionResult{Account: &account, Acquired: true, ReleaseFunc: func() { releases++ }}, nil
	}, nil)
	require.ErrorContains(t, err, "database unavailable")
	require.Nil(t, selection)
	require.Equal(t, 1, calls)
	require.Equal(t, 1, releases)
}

func TestSimpleGroupSelectionDeletedAccountRetriesWithinPrimary(t *testing.T) {
	accounts := []Account{
		{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
		{ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
	}
	repo := &simpleGroupTestRepo{groupAwareMockAccountRepo: newGroupAwareMockRepo(accounts)}
	releases := 0
	selection, err := selectSimpleGroupResult(simpleGroupTestContext(10, true), repo, nil, func(ctx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
		require.Equal(t, SimpleGroupPoolPrimary, simpleGroupPool(ctx))
		for i := range accounts {
			if _, skip := excluded[accounts[i].ID]; skip {
				continue
			}
			repo.getErr = nil
			if accounts[i].ID == 1 {
				repo.getErr = ErrAccountNotFound
			}
			return &AccountSelectionResult{Account: &accounts[i], Acquired: true, ReleaseFunc: func() { releases++ }}, nil
		}
		return nil, ErrNoAvailableAccounts
	}, nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), selection.Account.ID)
	require.Equal(t, 1, releases)
	releaseSimpleGroupSelection(selection)
	require.Equal(t, 2, releases)
}

func TestSimpleGroupSelectionProbeBudgetIsSharedAcrossPools(t *testing.T) {
	account := Account{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}}
	repo := newGroupAwareMockRepo([]Account{account})
	calls := 0
	selection, err := selectSimpleGroupResult(simpleGroupTestContext(10, true), repo, nil, func(ctx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
		calls++
		budget := openAISelectionProbeBudgetForContext(ctx)
		budget.enableLimit()
		budget.acquires = openAIAccountSelectionProbeLimit
		return &AccountSelectionResult{Account: &account, WaitPlan: &AccountWaitPlan{AccountID: account.ID}}, nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, SimpleGroupPoolPrimary, selection.SimpleGroupPool)
	require.NotNil(t, selection.WaitPlan)
	require.Equal(t, 1, calls)
}

func TestSimpleGroupSelectionReleasesDiscardedAndCancelled(t *testing.T) {
	accounts := []Account{{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}}, {ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}}}
	for _, cancelRequest := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelRequest), func(t *testing.T) {
			repo := &simpleGroupTestRepo{groupAwareMockAccountRepo: newGroupAwareMockRepo(accounts), fresh: map[int64]*Account{1: {ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}}}}
			ctx, cancel := context.WithCancel(simpleGroupTestContext(10, true))
			defer cancel()
			released := 0
			selection, err := selectSimpleGroupResult(ctx, repo, nil, func(ctx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
				for i := range accounts {
					if _, skip := excluded[accounts[i].ID]; !skip {
						if cancelRequest {
							cancel()
						}
						return &AccountSelectionResult{Account: &accounts[i], Acquired: true, ReleaseFunc: func() { released++ }}, nil
					}
				}
				return nil, ErrNoAvailableAccounts
			}, nil)
			require.Equal(t, 1, released)
			if cancelRequest {
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, selection)
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(2), selection.Account.ID)
				releaseSimpleGroupSelection(selection)
				require.Equal(t, 2, released)
			}
		})
	}
}

func TestGeminiSimpleGroupStickyAndForcedPlatform(t *testing.T) {
	accounts := []Account{{ID: 1, Platform: PlatformGemini, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}}, {ID: 2, Platform: PlatformGemini, Status: StatusActive, Schedulable: true, GroupIDs: []int64{20}}}
	cache := &mockGatewayCacheForPlatform{sessionBindings: map[string]int64{"gemini:s": 2}}
	svc := &GeminiMessagesCompatService{accountRepo: newGroupAwareMockRepo(accounts), cache: cache, cfg: &config.Config{RunMode: config.RunModeSimple}}
	groupID := int64(10)
	ctx := context.WithValue(simpleGroupTestContext(10, true), ctxkey.ForcePlatform, PlatformGemini)
	account, err := svc.SelectAccountForModelWithExclusions(ctx, &groupID, "s", "", nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), account.ID)
	require.Equal(t, int64(1), cache.sessionBindings["gemini:s"])
	account, err = svc.SelectAccountForModelWithExclusions(ctx, &groupID, "s", "", map[int64]struct{}{1: {}})
	require.NoError(t, err)
	require.Equal(t, int64(2), account.ID)
	ctx = context.WithValue(simpleGroupTestContext(10, false), ctxkey.ForcePlatform, PlatformGemini)
	account, err = svc.SelectAccountForModelWithExclusions(ctx, &groupID, "s", "", map[int64]struct{}{1: {}})
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.Nil(t, account)
}
