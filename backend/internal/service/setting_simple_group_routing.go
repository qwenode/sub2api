package service

import (
	"context"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

type SimpleModeGroupRoutingPolicy struct {
	Simple                    bool
	CrossGroupFallbackEnabled bool
}

type cachedSimpleGroupRoutingPolicy struct {
	enabled   bool
	expiresAt time.Time
}

func (s *SettingService) GetSimpleModeGroupRoutingPolicy(ctx context.Context) SimpleModeGroupRoutingPolicy {
	policy := SimpleModeGroupRoutingPolicy{}
	if s == nil || s.cfg == nil || s.cfg.RunMode != config.RunModeSimple {
		return policy
	}
	policy.Simple = true
	if s.cfg.SimpleModeGroupIsolationEnabled() {
		return policy
	}
	if s.settingRepo == nil {
		return policy
	}
	s.simpleGroupRoutingMu.Lock()
	defer s.simpleGroupRoutingMu.Unlock()
	if time.Now().Before(s.simpleGroupRoutingCache.expiresAt) {
		policy.CrossGroupFallbackEnabled = s.simpleGroupRoutingCache.enabled
		return policy
	}
	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gatewayForwardingDBTimeout)
	defer cancel()
	value, err := s.settingRepo.GetValue(dbCtx, SettingKeySimpleModeCrossGroupFallbackEnabled)
	ttl := 60 * time.Second
	if err != nil && !errors.Is(err, ErrSettingNotFound) {
		ttl = 5 * time.Second
	}
	policy.CrossGroupFallbackEnabled = err == nil && value == "true"
	s.simpleGroupRoutingCache = cachedSimpleGroupRoutingPolicy{enabled: policy.CrossGroupFallbackEnabled, expiresAt: time.Now().Add(ttl)}
	return policy
}

func (s *SettingService) persistSimpleGroupRoutingSettings(ctx context.Context, updates map[string]string) error {
	value, changed := updates[SettingKeySimpleModeCrossGroupFallbackEnabled]
	if !changed {
		return s.settingRepo.SetMultiple(ctx, updates)
	}
	s.simpleGroupRoutingMu.Lock()
	defer s.simpleGroupRoutingMu.Unlock()
	if err := s.settingRepo.SetMultiple(ctx, updates); err != nil {
		return err
	}
	s.simpleGroupRoutingCache = cachedSimpleGroupRoutingPolicy{enabled: value == "true", expiresAt: time.Now().Add(60 * time.Second)}
	return nil
}

func (s *SettingService) WithSimpleGroupRoutingPolicy(ctx context.Context, groupID *int64) context.Context {
	if s == nil {
		return ctx
	}
	return ensureSimpleGroupRoutingPolicy(ctx, s.cfg, s, groupID)
}
