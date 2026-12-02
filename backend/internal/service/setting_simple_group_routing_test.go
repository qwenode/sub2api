//go:build unit

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type simpleGroupSettingRepo struct {
	forwardedIPMigrationRepoStub
	readErr      error
	getAllErr    error
	readStarted  chan struct{}
	readContinue chan struct{}
}

type simpleGroupContextSettingRepo struct {
	*simpleGroupSettingRepo
	beforeRead  func()
	reads       int
	deadline    time.Time
	hasDeadline bool
}

func (r *simpleGroupContextSettingRepo) GetValue(ctx context.Context, key string) (string, error) {
	r.reads++
	if r.beforeRead != nil {
		r.beforeRead()
	}
	r.deadline, r.hasDeadline = ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return r.simpleGroupSettingRepo.GetValue(ctx, key)
}

func TestSimpleGroupRoutingCallerCancellationDoesNotPoisonCache(t *testing.T) {
	for _, scenario := range []string{"already cancelled", "expired deadline", "cancel during read"} {
		t.Run(scenario, func(t *testing.T) {
			repo := &simpleGroupContextSettingRepo{simpleGroupSettingRepo: &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: "true"}}}}
			svc := NewSettingService(repo, &config.Config{RunMode: config.RunModeSimple})
			svc.simpleGroupRoutingCache = cachedSimpleGroupRoutingPolicy{enabled: true, expiresAt: time.Now().Add(-time.Second)}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch scenario {
			case "already cancelled":
				cancel()
			case "expired deadline":
				var deadlineCancel context.CancelFunc
				ctx, deadlineCancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer deadlineCancel()
			case "cancel during read":
				repo.beforeRead = cancel
			}
			policy := svc.GetSimpleModeGroupRoutingPolicy(ctx)
			require.True(t, policy.CrossGroupFallbackEnabled)
			require.Error(t, ctx.Err())
			require.True(t, repo.hasDeadline)
			require.True(t, repo.deadline.After(time.Now()))
			require.LessOrEqual(t, time.Until(repo.deadline), gatewayForwardingDBTimeout)
			require.WithinDuration(t, time.Now().Add(time.Minute), svc.simpleGroupRoutingCache.expiresAt, time.Second)
			repo.readErr = errors.New("another read must not be needed")
			require.True(t, svc.GetSimpleModeGroupRoutingPolicy(context.Background()).CrossGroupFallbackEnabled)
			require.Equal(t, 1, repo.reads)
		})
	}
}

func (r *simpleGroupSettingRepo) GetValue(ctx context.Context, key string) (string, error) {
	if r.readErr != nil {
		return "", r.readErr
	}
	value, err := r.forwardedIPMigrationRepoStub.GetValue(ctx, key)
	if r.readStarted != nil {
		close(r.readStarted)
		<-r.readContinue
	}
	return value, err
}

func (r *simpleGroupSettingRepo) GetAll(context.Context) (map[string]string, error) {
	return r.values, r.getAllErr
}

func TestSimpleGroupRoutingPolicyDefaultsAndModes(t *testing.T) {
	for _, value := range []string{"", "false", "true", "null", "1", "TRUE"} {
		t.Run(value, func(t *testing.T) {
			repo := &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: value}}}
			svc := NewSettingService(repo, &config.Config{RunMode: config.RunModeSimple})
			policy := svc.GetSimpleModeGroupRoutingPolicy(context.Background())
			require.True(t, policy.Simple)
			require.Equal(t, value == "true", policy.CrossGroupFallbackEnabled)
		})
	}
	for _, cfg := range []*config.Config{nil, {RunMode: config.RunModeStandard}} {
		svc := &SettingService{cfg: cfg, settingRepo: &settingUpdateRepoStub{}}
		require.Equal(t, SimpleModeGroupRoutingPolicy{}, svc.GetSimpleModeGroupRoutingPolicy(context.Background()))
	}
	var svc *SettingService
	require.Equal(t, SimpleModeGroupRoutingPolicy{}, svc.GetSimpleModeGroupRoutingPolicy(context.Background()))
}

func TestSimpleGroupRoutingPolicySaveAndOmit(t *testing.T) {
	ctx := context.Background()
	repo := &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{}}}
	svc := NewSettingService(repo, &config.Config{RunMode: config.RunModeSimple})
	require.False(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	require.NoError(t, svc.UpdateSettings(ctx, &SystemSettings{SimpleModeCrossGroupFallbackEnabled: true}))
	require.True(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	require.Equal(t, "true", repo.values[SettingKeySimpleModeCrossGroupFallbackEnabled])
	require.NoError(t, svc.UpdateSettingsOmitting(ctx, &SystemSettings{}, OmittedSettingKeys{SettingKeySimpleModeCrossGroupFallbackEnabled: {}}))
	require.True(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	require.NotContains(t, repo.updates, SettingKeySimpleModeCrossGroupFallbackEnabled)
	repo.setMultipleErr = errors.New("write failed")
	require.ErrorContains(t, svc.UpdateSettings(ctx, &SystemSettings{}), "write failed")
	require.True(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	repo.setMultipleErr = nil
	repo.getAllErr = errors.New("refresh failed")
	require.NoError(t, svc.UpdateSettingsOmitting(ctx, &SystemSettings{}, OmittedSettingKeys{SettingKeyAllowUngroupedKeyScheduling: {}}))
	require.False(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	require.Equal(t, "false", repo.values[SettingKeySimpleModeCrossGroupFallbackEnabled])
}

func TestSimpleGroupRoutingPolicyExpiryAndReadFailure(t *testing.T) {
	ctx := context.Background()
	repo := &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: "true"}}}
	svc := NewSettingService(repo, &config.Config{RunMode: config.RunModeSimple})
	require.True(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	repo.readErr = errors.New("database unavailable")
	require.True(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	svc.simpleGroupRoutingCache.expiresAt = time.Now().Add(-time.Second)
	require.False(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	require.WithinDuration(t, time.Now().Add(5*time.Second), svc.simpleGroupRoutingCache.expiresAt, time.Second)
	repo.readErr = nil
	svc.simpleGroupRoutingCache.expiresAt = time.Now().Add(-time.Second)
	require.True(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
	require.WithinDuration(t, time.Now().Add(60*time.Second), svc.simpleGroupRoutingCache.expiresAt, time.Second)
}

func TestSimpleGroupRoutingOldReadCannotOverwriteSave(t *testing.T) {
	ctx := context.Background()
	repo := &simpleGroupSettingRepo{
		forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: "true"}},
		readStarted:                  make(chan struct{}), readContinue: make(chan struct{}),
	}
	svc := NewSettingService(repo, &config.Config{RunMode: config.RunModeSimple})
	readDone := make(chan struct{})
	go func() { svc.GetSimpleModeGroupRoutingPolicy(ctx); close(readDone) }()
	<-repo.readStarted
	writeDone := make(chan error, 1)
	go func() { writeDone <- svc.UpdateSettings(ctx, &SystemSettings{}) }()
	close(repo.readContinue)
	<-readDone
	require.NoError(t, <-writeDone)
	require.False(t, svc.GetSimpleModeGroupRoutingPolicy(ctx).CrossGroupFallbackEnabled)
}

func TestSimpleGroupRoutingRequestSnapshotIsImmutable(t *testing.T) {
	repo := &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{}}}
	cfg := &config.Config{RunMode: config.RunModeSimple}
	svc := NewSettingService(repo, cfg)
	groupID := int64(11)
	ctx := ensureSimpleGroupRoutingPolicy(context.Background(), cfg, svc, &groupID)
	groupID = 22
	require.NoError(t, svc.UpdateSettings(context.Background(), &SystemSettings{SimpleModeCrossGroupFallbackEnabled: true}))
	same := ensureSimpleGroupRoutingPolicy(ctx, cfg, svc, &groupID)
	snapshot := same.Value(simpleGroupRoutingContextKey{}).(simpleGroupRoutingSnapshot)
	require.Equal(t, int64(11), snapshot.groupID)
	require.False(t, snapshot.policy.CrossGroupFallbackEnabled)
	fresh := ensureSimpleGroupRoutingPolicy(context.Background(), cfg, svc, &groupID)
	require.True(t, fresh.Value(simpleGroupRoutingContextKey{}).(simpleGroupRoutingSnapshot).policy.CrossGroupFallbackEnabled)
}
