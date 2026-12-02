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

type simpleGroupRecoverySnapshotCache struct {
	*transientExpirySnapshotCache
	snapshotErr error
	accountErr  error
}

func (c *simpleGroupRecoverySnapshotCache) GetSnapshot(ctx context.Context, bucket SchedulerBucket) ([]*Account, bool, error) {
	if c.snapshotErr != nil {
		return nil, false, c.snapshotErr
	}
	return c.transientExpirySnapshotCache.GetSnapshot(ctx, bucket)
}

func (c *simpleGroupRecoverySnapshotCache) GetAccount(_ context.Context, id int64) (*Account, error) {
	if c.accountErr != nil {
		return nil, c.accountErr
	}
	for _, account := range c.accounts {
		if account.ID == id {
			return account, nil
		}
	}
	return nil, nil
}

type simpleGroupRecoveryStickyCache struct {
	schedulerTestGatewayCache
	readErr error
}

func (c *simpleGroupRecoveryStickyCache) GetSessionAccountID(ctx context.Context, groupID int64, session string) (int64, error) {
	if c.readErr != nil {
		return 0, c.readErr
	}
	return c.schedulerTestGatewayCache.GetSessionAccountID(ctx, groupID, session)
}

func TestSimpleGroupCacheRecoveryThroughSelectors(t *testing.T) {
	cacheErr, dbErr := errors.New("cache unavailable"), errors.New("database unavailable")
	for _, provider := range []string{"gateway", "openai", "gemini"} {
		for _, fallback := range []bool{false, true} {
			for _, scenario := range []struct {
				name                                      string
				snapshotErr, accountErr, stickyErr, dbErr error
				busy, empty                               bool
				wantErr                                   error
			}{
				{name: "snapshot recovered", snapshotErr: cacheErr},
				{name: "account recovered", accountErr: cacheErr},
				{name: "sticky recovered", stickyErr: cacheErr},
				{name: "both recovered", snapshotErr: cacheErr, accountErr: cacheErr},
				{name: "keep primary wait", snapshotErr: cacheErr, busy: true},
				{name: "empty primary cannot expand", snapshotErr: cacheErr, empty: true, wantErr: cacheErr},
				{name: "database failure", snapshotErr: cacheErr, dbErr: dbErr, wantErr: dbErr},
			} {
				if provider == "gemini" && scenario.busy {
					continue
				}
				t.Run(fmt.Sprintf("%s/%t/%s", provider, fallback, scenario.name), func(t *testing.T) {
					platform := PlatformOpenAI
					if provider == "gemini" {
						platform = PlatformGemini
					}
					accounts := []Account{
						{ID: 1, Platform: platform, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{10}},
						{ID: 2, Platform: platform, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{20}},
					}
					if scenario.empty {
						accounts = accounts[1:]
					}
					repo := newGroupAwareMockRepo(accounts)
					if scenario.dbErr != nil {
						repo.listPlatformFunc = func(context.Context, string) ([]Account, error) { return nil, scenario.dbErr }
					}
					cache := &simpleGroupRecoverySnapshotCache{transientExpirySnapshotCache: &transientExpirySnapshotCache{hit: true}, snapshotErr: scenario.snapshotErr, accountErr: scenario.accountErr}
					for i := range accounts {
						cache.accounts = append(cache.accounts, &accounts[i])
					}
					cfg := &config.Config{RunMode: config.RunModeSimple}
					cfg.Gateway.Scheduling.DbFallbackEnabled = true
					cfg.Gateway.Scheduling.StickySessionMaxWaiting = 3
					cfg.Gateway.Scheduling.FallbackMaxWaiting = 3
					cfg.Gateway.Scheduling.FallbackWaitTimeout = time.Second
					snapshot := NewSchedulerSnapshotService(cache, nil, repo, nil, cfg)
					sticky := &simpleGroupRecoveryStickyCache{readErr: scenario.stickyErr}
					var acquired, released []int64
					concurrency := NewConcurrencyService(schedulerTestConcurrencyCache{acquireResults: map[int64]bool{1: !scenario.busy}, acquiredIDs: &acquired, releasedIDs: &released})
					groupID := int64(10)
					ctx := context.WithValue(simpleGroupTestContext(groupID, fallback), ctxkey.ForcePlatform, platform)
					var selection *AccountSelectionResult
					var err error
					switch provider {
					case "gateway":
						svc := &GatewayService{cfg: cfg, accountRepo: repo, schedulerSnapshot: snapshot, cache: sticky, concurrencyService: concurrency}
						selection, err = svc.SelectAccountWithLoadAwareness(ctx, &groupID, "recovery", "", nil, "", 0)
					case "openai":
						svc := &OpenAIGatewayService{cfg: cfg, accountRepo: repo, schedulerSnapshot: snapshot, cache: sticky, concurrencyService: concurrency}
						selection, err = svc.SelectAccountWithLoadAwareness(ctx, &groupID, "recovery", "", nil)
					case "gemini":
						svc := &GeminiMessagesCompatService{cfg: cfg, accountRepo: repo, schedulerSnapshot: snapshot, cache: sticky}
						var account *Account
						account, err = svc.SelectAccountForModelWithExclusions(ctx, &groupID, "recovery", "", nil)
						if account != nil {
							selection = &AccountSelectionResult{Account: account, Acquired: true}
						}
					}
					defer releaseSimpleGroupSelection(selection)
					require.NotContains(t, acquired, int64(2))
					if scenario.wantErr != nil {
						require.ErrorIs(t, err, scenario.wantErr)
						require.Nil(t, selection)
						return
					}
					require.NoError(t, err)
					require.NotNil(t, selection)
					require.Equal(t, int64(1), selection.Account.ID)
					require.Empty(t, released)
					if scenario.busy {
						require.False(t, selection.Acquired)
						require.Equal(t, int64(1), selection.WaitPlan.AccountID)
					} else {
						require.True(t, selection.Acquired)
					}
				})
			}
		}
	}
}

func TestSimpleGroupCacheRecoveryDoesNotMaskCommitDecision(t *testing.T) {
	for _, registrationErr := range []error{nil, errors.New("registration unavailable")} {
		t.Run(fmt.Sprint(registrationErr), func(t *testing.T) {
			accounts := []Account{
				{ID: 1, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
				{ID: 2, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}},
			}
			releases := 0
			selection, err := selectSimpleGroupResult(simpleGroupTestContext(10, true), newGroupAwareMockRepo(accounts), nil, func(ctx context.Context, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
				require.Equal(t, SimpleGroupPoolPrimary, simpleGroupPool(ctx))
				recordSimpleGroupSelectionError(ctx, errors.New("recovered cache read"))
				for i := range accounts {
					if _, skip := excluded[accounts[i].ID]; !skip {
						return &AccountSelectionResult{Account: &accounts[i], Acquired: true, ReleaseFunc: func() { releases++ }}, nil
					}
				}
				return nil, ErrNoAvailableAccounts
			}, func(ctx context.Context, result *AccountSelectionResult) bool {
				if result.Account.ID == 1 {
					recordSimpleGroupSelectionError(ctx, registrationErr)
					return false
				}
				return true
			})
			defer releaseSimpleGroupSelection(selection)
			require.Equal(t, 1, releases)
			if registrationErr != nil {
				require.ErrorIs(t, err, registrationErr)
				require.Nil(t, selection)
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(2), selection.Account.ID)
			}
		})
	}
}
