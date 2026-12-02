//go:build unit

package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestOpenAISimpleGroupSchedulers(t *testing.T) {
	defer resetOpenAIAdvancedSchedulerSettingCacheForTest()
	for _, advanced := range []bool{false, true} {
		for _, loadBatch := range []bool{false, true} {
			for _, test := range []struct {
				name     string
				busy     map[int64]bool
				sticky   int64
				want     int64
				acquired bool
				pool     SimpleGroupPool
			}{
				{"outside sticky", map[int64]bool{}, 38103, 38101, true, SimpleGroupPoolPrimary},
				{"busy primary sticky", map[int64]bool{38101: false}, 38101, 38102, true, SimpleGroupPoolPrimary},
				{"fallback", map[int64]bool{38101: false, 38102: false}, 38101, 38103, true, SimpleGroupPoolFallback},
				{"wait primary", map[int64]bool{38101: false, 38102: false, 38103: false}, 38101, 38101, false, SimpleGroupPoolPrimary},
			} {
				t.Run(fmt.Sprintf("%t/%t/%s", advanced, loadBatch, test.name), func(t *testing.T) {
					accounts := newLegacySchedulerDecisionTestAccounts(10, true)
					external := accounts[0]
					external.ID = 38103
					external.GroupIDs = []int64{20}
					external.Priority = -1
					accounts = append(accounts, external)
					svc := newLegacySchedulerDecisionTestService(accounts, loadBatch, schedulerTestConcurrencyCache{acquireResults: test.busy})
					svc.cfg.RunMode = config.RunModeSimple
					svc.cfg.Gateway.Scheduling.StickySessionMaxWaiting = 3
					svc.cfg.Gateway.Scheduling.FallbackMaxWaiting = 3
					svc.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService(fmt.Sprint(advanced))
					groupID := int64(10)
					require.NoError(t, svc.setStickySessionAccountID(context.Background(), &groupID, "simple-session", test.sticky, time.Hour))
					selection, decision, err := svc.SelectAccountWithSchedulerForCapability(simpleGroupTestContext(10, true), &groupID, "", "simple-session", "gpt-5.1", nil, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true)
					require.NoError(t, err)
					require.Equal(t, test.want, selection.Account.ID)
					require.Equal(t, test.want, decision.SelectedAccountID)
					require.Equal(t, test.acquired, selection.Acquired)
					require.Equal(t, test.pool, selection.SimpleGroupPool)
					bound, err := svc.getStickySessionAccountID(context.Background(), &groupID, "simple-session")
					require.NoError(t, err)
					require.Equal(t, test.want, bound)
					require.Equal(t, int64(10), groupID)
					releaseSimpleGroupSelection(selection)
				})
			}
		}
	}
}

func TestOpenAISimpleGroupPreviousResponseRetainsOwner(t *testing.T) {
	defer resetOpenAIAdvancedSchedulerSettingCacheForTest()
	for _, advanced := range []bool{false, true} {
		for _, fallback := range []bool{false, true} {
			t.Run(fmt.Sprintf("%t/%t", advanced, fallback), func(t *testing.T) {
				accounts := newLegacySchedulerDecisionTestAccounts(10, true)
				accounts[1].GroupIDs = []int64{20}
				svc := newLegacySchedulerDecisionTestService(accounts, true, schedulerTestConcurrencyCache{})
				svc.cfg.RunMode = config.RunModeSimple
				svc.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService(fmt.Sprint(advanced))
				groupID := int64(10)
				require.NoError(t, svc.getOpenAIWSStateStore().BindResponseAccount(context.Background(), groupID, "resp_simple", 38102, time.Hour))
				selection, _, err := svc.SelectAccountWithSchedulerForCapability(simpleGroupTestContext(10, fallback), &groupID, "resp_simple", "", "gpt-5.1", nil, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true)
				if fallback {
					require.NoError(t, err)
					require.Equal(t, int64(38102), selection.Account.ID)
					require.Equal(t, SimpleGroupPoolFallback, selection.SimpleGroupPool)
					releaseSimpleGroupSelection(selection)
				} else {
					require.Error(t, err)
					require.Nil(t, selection)
				}
				bound, err := svc.getOpenAIWSStateStore().GetResponseAccount(context.Background(), groupID, "resp_simple")
				require.NoError(t, err)
				require.Equal(t, int64(38102), bound)
			})
		}
	}
}

func TestOpenAISimpleGroupNewTurnRefreshesPolicyAndMembership(t *testing.T) {
	accounts := newLegacySchedulerDecisionTestAccounts(10, true)
	accounts[1].GroupIDs = []int64{20}
	cfg := &config.Config{RunMode: config.RunModeSimple}
	repo := &simpleGroupSettingRepo{forwardedIPMigrationRepoStub: forwardedIPMigrationRepoStub{values: map[string]string{SettingKeySimpleModeCrossGroupFallbackEnabled: "true"}}}
	settings := NewSettingService(repo, cfg)
	svc := &OpenAIGatewayService{cfg: cfg, settingService: settings, accountRepo: schedulerTestOpenAIAccountRepo{accounts: accounts}}
	groupID := int64(10)
	ctx, err := svc.WithSimpleGroupRoutingTurn(simpleGroupTestContext(10, false), &groupID, &accounts[1])
	require.NoError(t, err)
	require.Equal(t, SimpleGroupPoolFallback, simpleGroupPool(ctx))
	require.NoError(t, settings.UpdateSettings(context.Background(), &SystemSettings{}))
	_, err = svc.WithSimpleGroupRoutingTurn(ctx, &groupID, &accounts[1])
	require.ErrorContains(t, err, "reconnect required")
	_, err = svc.WithSimpleGroupRoutingTurn(ctx, &groupID, &accounts[0])
	require.NoError(t, err)
	accounts[0].GroupIDs = []int64{20}
	_, err = svc.WithSimpleGroupRoutingTurn(ctx, &groupID, &accounts[0])
	require.ErrorContains(t, err, "reconnect required")
}

func TestOpenAISimpleGroupImageSizesCompletePrimaryBeforeFallback(t *testing.T) {
	defer resetOpenAIAdvancedSchedulerSettingCacheForTest()
	for _, mode := range openAIImageSizeSchedulerModes {
		t.Run(mode.name, func(t *testing.T) {
			primary := newOpenAIImageSizeTestAccount(1, 10, "4K")
			primary.GroupIDs = []int64{10}
			external := newOpenAIImageSizeTestAccount(2, 0)
			external.GroupIDs = []int64{20}
			svc := newOpenAIImageSizeSchedulerTestService(mode, []Account{primary, external}, nil, schedulerTestConcurrencyCache{})
			svc.cfg.RunMode = config.RunModeSimple
			groupID := int64(10)
			ctx := WithOpenAIImageSizeRouting(simpleGroupTestContext(groupID, true), "")
			selection, _, err := svc.SelectAccountWithSchedulerForImages(ctx, &groupID, "", "gpt-image-2", nil, OpenAIImagesCapabilityNative)
			require.NoError(t, err)
			require.Equal(t, primary.ID, selection.Account.ID)
			require.Equal(t, SimpleGroupPoolPrimary, selection.SimpleGroupPool)
			releaseSimpleGroupSelection(selection)
		})
	}
}
