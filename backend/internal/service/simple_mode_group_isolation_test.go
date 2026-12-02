//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

func TestSimpleModeGroupIsolationOpenAISelection(t *testing.T) {
	groupA, groupB, emptyGroup := int64(10), int64(20), int64(30)
	accounts := []Account{
		{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Priority: 1, GroupIDs: []int64{groupA}},
		{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Priority: 2, GroupIDs: []int64{groupB}},
		{ID: 3, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Priority: 3},
	}
	repo := schedulerGroupAwareOpenAIAccountRepo{schedulerTestOpenAIAccountRepo{accounts: accounts}}
	for _, tt := range []struct {
		name     string
		isolate  bool
		fallback bool
		group    *int64
		wantID   int64
	}{
		{"default strict group", false, false, &groupB, 2},
		{"fallback still prefers own group", false, true, &groupB, 2},
		{"fallback serves empty group", false, true, &emptyGroup, 1},
		{"default empty group", false, false, &emptyGroup, 0},
		{"default unbound key", false, false, nil, 3},
		{"bound key", true, false, &groupB, 2},
		{"unbound key", true, false, nil, 3},
		{"empty group", true, false, &emptyGroup, 0},
		{"isolation overrides fallback", true, true, &emptyGroup, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{
				RunMode: config.RunModeSimple, SimpleMode: config.SimpleModeConfig{GroupIsolation: tt.isolate},
			}
			value := "false"
			if tt.fallback {
				value = "true"
			}
			settings := &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{
				values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: value},
			}}
			svc := &OpenAIGatewayService{accountRepo: repo, cfg: cfg, settingService: NewSettingService(settings, cfg)}
			account, err := svc.SelectAccountForModel(context.Background(), tt.group, "", "gpt-5.1")
			if tt.wantID == 0 {
				require.Error(t, err)
				require.Nil(t, account)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantID, account.ID)
		})
	}
}

func TestSimpleModeGroupIsolationSnapshot(t *testing.T) {
	cfg := &config.Config{RunMode: config.RunModeSimple, SimpleMode: config.SimpleModeConfig{GroupIsolation: true}}
	cfg.Gateway.Scheduling.DbFallbackEnabled = true
	groupA, groupB := int64(10), int64(20)
	repo := newBatchAccountQueryRepo()
	svc := NewSchedulerSnapshotService(nil, nil, repo, nil, cfg)
	bucket := svc.bucketFor(&groupB, PlatformOpenAI, SchedulerModeSingle)
	require.Equal(t, groupB, bucket.GroupID)
	require.ElementsMatch(t, []int64{groupA, groupB}, svc.normalizeGroupIDs([]int64{groupA, groupB}))
	_, _, err := svc.ListSchedulableAccounts(context.Background(), &groupB, PlatformOpenAI, false)
	require.NoError(t, err)
	require.Equal(t, 1, repo.callCount(batchAccountQueryKey{groupID: groupB, platform: PlatformOpenAI}))

	// A previous shared-mode process may have published the full platform pool.
	svc.cache = &openAISnapshotCacheStub{snapshotAccounts: []*Account{
		{ID: 1, Status: StatusActive, Schedulable: true, GroupIDs: []int64{groupA}},
		{ID: 2, Status: StatusActive, Schedulable: true, AccountGroups: []AccountGroup{{GroupID: groupB}}},
		{ID: 3, Status: StatusActive, Schedulable: true},
	}}
	for _, tt := range []struct {
		group *int64
		id    int64
	}{{&groupB, 2}, {nil, 3}} {
		got, _, err := svc.ListSchedulableAccounts(context.Background(), tt.group, PlatformOpenAI, false)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, tt.id, got[0].ID)
	}
}

func TestSimpleModeGroupIsolationRetryAfter(t *testing.T) {
	groupID := int64(20)
	for _, platform := range []string{PlatformAnthropic, PlatformOpenAI} {
		for _, tt := range []struct {
			name     string
			isolate  bool
			fallback bool
			want     int
		}{
			{"strict ignores foreign cooldown", false, false, 90},
			{"fallback includes foreign capacity", false, true, 0},
			{"isolation overrides fallback", true, true, 90},
		} {
			t.Run(platform+"/"+tt.name, func(t *testing.T) {
				cfg := &config.Config{RunMode: config.RunModeSimple, SimpleMode: config.SimpleModeConfig{GroupIsolation: tt.isolate}}
				value := "false"
				if tt.fallback {
					value = "true"
				}
				settings := NewSettingService(&simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{
					values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: value},
				}}, cfg)
				repo := &mockAccountRepoForPlatform{accounts: []Account{
					retryAfterTestAccount(1, platform, groupID, 90*time.Second),
					retryAfterTestAccount(2, platform, groupID+1, 0),
				}}
				var svc ModelAvailabilityDiagnoser = &GatewayService{cfg: cfg, accountRepo: repo, settingService: settings}
				if platform == PlatformOpenAI {
					svc = &OpenAIGatewayService{cfg: cfg, accountRepo: repo, settingService: settings}
				}
				diag := svc.DiagnoseModelAvailabilityForPlatform(context.Background(), &groupID, "claude-opus-4-8", platform)
				require.True(t, diag.HasModelSupport)
				if tt.want == 0 {
					require.Zero(t, diag.RetryAfterSeconds)
				} else {
					require.InDelta(t, tt.want, diag.RetryAfterSeconds, 2)
				}
			})
		}
	}
}

func TestSimpleModeGroupIsolationGeminiForcedAndSticky(t *testing.T) {
	ctx := context.WithValue(context.Background(), ctxkey.ForcePlatform, PlatformGemini)
	group := int64(20)
	foreign := Account{ID: 1, Platform: PlatformGemini, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10}}
	for _, session := range []string{"", "old-session"} {
		cache := &mockGatewayCacheForGemini{sessionBindings: map[string]int64{"gemini:old-session": foreign.ID}}
		svc := &GeminiMessagesCompatService{
			cfg:   &config.Config{RunMode: config.RunModeSimple, SimpleMode: config.SimpleModeConfig{GroupIsolation: true}},
			cache: cache,
			accountRepo: &mockAccountRepoForGemini{
				accountsByID: map[int64]*Account{foreign.ID: &foreign},
				listByGroupFunc: func(context.Context, int64, []string) ([]Account, error) {
					return nil, nil
				},
				listByPlatformFunc: func(context.Context, []string) ([]Account, error) {
					t.Fatal("an empty group must not fall back to the platform pool")
					return nil, nil
				},
			},
		}
		account, err := svc.SelectAccountForModel(ctx, &group, session, "gemini-2.5-flash")
		require.Error(t, err)
		require.Nil(t, account)
	}
}

func TestSimpleModeGroupIsolationPreviousResponse(t *testing.T) {
	ctx := context.Background()
	group := int64(20)
	foreign := Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true}
	store := NewOpenAIWSStateStore(&schedulerTestGatewayCache{})
	svc := &OpenAIGatewayService{
		cfg:                &config.Config{RunMode: config.RunModeSimple, SimpleMode: config.SimpleModeConfig{GroupIsolation: true}},
		accountRepo:        schedulerTestOpenAIAccountRepo{accounts: []Account{foreign}},
		openaiWSStateStore: store,
	}
	const responseID = "resp_pre_isolation"
	require.NoError(t, store.BindResponseAccount(ctx, group, responseID, foreign.ID, time.Hour))
	selection, err := svc.SelectAccountByPreviousResponseID(ctx, &group, responseID, "gpt-5.1", nil, false)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.Nil(t, selection)
	bound, err := store.GetResponseAccount(ctx, group, responseID)
	require.NoError(t, err)
	require.Equal(t, foreign.ID, bound)
}

func TestSimpleModeGroupIsolationRechecksHydratedAccount(t *testing.T) {
	group := int64(20)
	candidate := &Account{ID: 1, GroupIDs: []int64{group}}
	cache := &snapshotHydrationCache{accounts: map[int64]*Account{1: {ID: 1, GroupIDs: []int64{10}}}}
	cfg := &config.Config{RunMode: config.RunModeSimple, SimpleMode: config.SimpleModeConfig{GroupIsolation: true}}
	svc := &GatewayService{cfg: cfg, schedulerSnapshot: NewSchedulerSnapshotService(cache, nil, nil, nil, cfg)}
	released := 0
	selection, err := svc.newSelectionResult(context.Background(), &group, candidate, true, func() { released++ }, nil)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.Nil(t, selection)
	require.Equal(t, 1, released)
}
