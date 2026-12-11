package service

import (
	"fmt"

	"github.com/Wei-Shaw/sub2api/internal/domain"
)

const (
	StatusActive   = domain.StatusActive
	StatusDisabled = domain.StatusDisabled
	StatusError    = domain.StatusError
	StatusUnused   = domain.StatusUnused
	StatusUsed     = domain.StatusUsed
	StatusExpired  = domain.StatusExpired
)

const (
	RoleAdmin = domain.RoleAdmin
	RoleUser  = domain.RoleUser
)

const (
	AffiliateRebateRateDefault          = 20.0
	AffiliateRebateRateMin              = 0.0
	AffiliateRebateRateMax              = 100.0
	AffiliateEnabledDefault             = false
	AffiliateRebateFreezeHoursDefault   = 0
	AffiliateRebateFreezeHoursMax       = 720
	AffiliateRebateDurationDaysDefault  = 0
	AffiliateRebateDurationDaysMax      = 3650
	AffiliateRebatePerInviteeCapDefault = 0.0
	AdminRechargeRebateEnabledDefault   = false
)

const (
	PlatformAnthropic   = domain.PlatformAnthropic
	PlatformOpenAI      = domain.PlatformOpenAI
	PlatformGemini      = domain.PlatformGemini
	PlatformAntigravity = domain.PlatformAntigravity
	PlatformGrok        = domain.PlatformGrok
	PlatformKimi        = domain.PlatformKimi
	PlatformZhipu       = domain.PlatformZhipu
	PlatformDeepseek    = domain.PlatformDeepseek
	PlatformMiniMax     = domain.PlatformMiniMax
	PlatformOpenCodeGo  = domain.PlatformOpenCodeGo
	PlatformTypeSafe    = domain.PlatformTypeSafe
	PlatformCommandCode = domain.PlatformCommandCode
	PlatformCline       = domain.PlatformCline
	// PlatformOllamaCloud 是 Ollama Cloud 订阅制聚合上游。
	PlatformOllamaCloud = domain.PlatformOllamaCloud
	PlatformComposite   = domain.PlatformComposite
	PlatformKiro        = "kiro"
)

const (
	AccountModePayG   = domain.AccountModePayG
	AccountModeCoding = domain.AccountModeCoding
	AccountModeZen    = domain.AccountModeZen
	AccountModeGo     = domain.AccountModeGo

	AccountModeOllamaLegacy  = domain.AccountModeOllamaLegacy  // Ollama Cloud legacy：5h / 7d 滚动窗口
	AccountModeOllamaCredits = domain.AccountModeOllamaCredits // Ollama Cloud 月度美元信用池
)

const (
	APIProtocolChatCompletions = domain.APIProtocolChatCompletions
	APIProtocolAnthropic       = domain.APIProtocolAnthropic
	APIProtocolResponses       = domain.APIProtocolResponses
	APIProtocolAdaptive        = domain.APIProtocolAdaptive
)

const (
	DefaultKimiPayGBaseURL    = "https://api.moonshot.cn/v1"
	DefaultKimiCodingBaseURL  = "https://api.kimi.com/coding/v1"
	DefaultZhipuPayGBaseURL   = "https://open.bigmodel.cn/api/paas/v4"
	DefaultZhipuCodingBaseURL = "https://open.bigmodel.cn/api/coding/paas/v4"
	DefaultDeepseekBaseURL    = "https://api.deepseek.com"
	DefaultMiniMaxBaseURL     = "https://api.minimaxi.com/v1"
	DefaultOpenCodeGoBaseURL  = "https://opencode.ai/zen/go/v1"
	DefaultOpenCodeZenBaseURL = "https://opencode.ai/zen/v1"
	// Ollama Cloud：Chat Completions / Responses 共用带 /v1 的基址。
	DefaultOllamaCloudBaseURL = "https://ollama.com/v1"
	// Command Code Provider API：Chat Completions / Responses / models 共用 /provider/v1 基址。
	DefaultCommandCodeBaseURL = "https://api.commandcode.ai/provider/v1"
	DefaultClineBaseURL       = "https://api.cline.bot/api/v1"
)

const (
	DefaultKimiPayGAnthropicBaseURL    = "https://api.moonshot.cn/anthropic"
	DefaultKimiCodingAnthropicBaseURL  = "https://api.kimi.com/coding"
	DefaultZhipuAnthropicBaseURL       = "https://open.bigmodel.cn/api/anthropic"
	DefaultDeepseekAnthropicBaseURL    = "https://api.deepseek.com/anthropic"
	DefaultMiniMaxAnthropicBaseURL     = "https://api.minimaxi.com/anthropic"
	DefaultOpenCodeGoAnthropicBaseURL  = "https://opencode.ai/zen/go"
	DefaultOpenCodeZenAnthropicBaseURL = "https://opencode.ai/zen"
	// Ollama Cloud Anthropic 基址不含 /v1：nativeAnthropicTargetURL 会再拼 /v1/messages。
	DefaultOllamaCloudAnthropicBaseURL = "https://ollama.com"
	// Command Code 的 Anthropic 端点为 /provider/v1/messages（Claude 系模型只在此端点提供）。
	DefaultCommandCodeAnthropicBaseURL = "https://api.commandcode.ai/provider"
)

func IsCNProvider(platform string) bool {
	return domain.IsCNProviderPlatform(platform)
}

func IsOpenCodeGo(platform string) bool {
	return platform == PlatformOpenCodeGo
}

// IsOllamaCloud 报告 platform 是否为 Ollama Cloud 多协议 API Key 网关。
func IsOllamaCloud(platform string) bool {
	return platform == PlatformOllamaCloud
}

// IsMultiProtocolAPIKeyProvider 报告 platform 是否为多协议 API Key 网关
// （国产供应商 + OpenCode）：走 OpenAI 网关、支持 adaptive 协议分流。
// 归属以 provider profile 登记为准（见 provider_profile.go）。
func IsMultiProtocolAPIKeyProvider(platform string) bool {
	return LookupProviderProfile(platform) != nil
}

var AllowedQuotaPlatforms = domain.ConcretePlatformIDs()

// AllowedSchedulingThresholdPlatforms 是允许设置账号自动停调阈值的平台列表。
// openai/anthropic/grok 有原生用量窗口；kimi/zhipu/minimax 的 Coding Plan 同样暴露
// 5h/weekly 滚动窗口，纳入阈值评估。deepseek 为余额型，走余额检测而非阈值。
// OpenCode Go 与 Command Code 的订阅套餐另有月度窗口。
// ollama_cloud 仅 legacy 账号有 5h/7d 滚动窗口可等 reset；credits 型是月度美元
// 信用池、没有窗口 reset，评估器候选恒空（见 ollamaCloudThresholdCandidates）。
var AllowedSchedulingThresholdPlatforms = []string{
	PlatformOpenAI,
	PlatformAnthropic,
	PlatformGrok,
	PlatformKimi,
	PlatformZhipu,
	PlatformMiniMax,
	PlatformOpenCodeGo,
	PlatformCommandCode,
	PlatformOllamaCloud,
}

func IsAllowedQuotaPlatform(s string) bool {
	for _, p := range AllowedQuotaPlatforms {
		if p == s {
			return true
		}
	}
	return false
}

const (
	AccountTypeOAuth          = domain.AccountTypeOAuth
	AccountTypeSetupToken     = domain.AccountTypeSetupToken
	AccountTypeAPIKey         = domain.AccountTypeAPIKey
	AccountTypeUpstream       = domain.AccountTypeUpstream
	AccountTypeBedrock        = domain.AccountTypeBedrock
	AccountTypeServiceAccount = domain.AccountTypeServiceAccount
)

const (
	RedeemTypeBalance          = domain.RedeemTypeBalance
	RedeemTypeConcurrency      = domain.RedeemTypeConcurrency
	RedeemTypeSubscription     = domain.RedeemTypeSubscription
	RedeemTypeInvitation       = domain.RedeemTypeInvitation
	RedeemTypeAffiliateBalance = "affiliate_balance"
)

const (
	PromoCodeStatusActive   = domain.PromoCodeStatusActive
	PromoCodeStatusDisabled = domain.PromoCodeStatusDisabled
)

const (
	AdjustmentTypeAdminBalance     = domain.AdjustmentTypeAdminBalance
	AdjustmentTypeAdminConcurrency = domain.AdjustmentTypeAdminConcurrency
)

const (
	SubscriptionTypeStandard     = domain.SubscriptionTypeStandard
	SubscriptionTypeSubscription = domain.SubscriptionTypeSubscription
)

const (
	SubscriptionStatusActive    = domain.SubscriptionStatusActive
	SubscriptionStatusExpired   = domain.SubscriptionStatusExpired
	SubscriptionStatusSuspended = domain.SubscriptionStatusSuspended
	SubscriptionStatusRevoked   = "revoked"
)

const LinuxDoConnectSyntheticEmailDomain = "@linuxdo-connect.invalid"

const OIDCConnectSyntheticEmailDomain = "@oidc-connect.invalid"

const WeChatConnectSyntheticEmailDomain = "@wechat-connect.invalid"

const DingTalkConnectSyntheticEmailDomain = "@dingtalk-connect.invalid"

const (
	SettingKeyRegistrationEnabled                 = "registration_enabled"
	SettingKeyEmailVerifyEnabled                  = "email_verify_enabled"
	SettingKeyRegistrationEmailSuffixWhitelist    = "registration_email_suffix_whitelist"
	SettingKeyRegistrationEmailDomainQuotaEnabled = "registration_email_domain_quota_enabled"
	SettingKeyRegistrationEmailBlacklist          = "registration_email_blacklist"
	SettingKeyPromoCodeEnabled                    = "promo_code_enabled"
	SettingKeyPasswordResetEnabled                = "password_reset_enabled"
	SettingKeyFrontendURL                         = "frontend_url"
	SettingKeyInvitationCodeEnabled               = "invitation_code_enabled"
	SettingKeyAffiliateEnabled                    = "affiliate_enabled"
	SettingKeyAffiliateRebateRate                 = "affiliate_rebate_rate"
	SettingKeyAffiliateRebateFreezeHours          = "affiliate_rebate_freeze_hours"
	SettingKeyAffiliateRebateDurationDays         = "affiliate_rebate_duration_days"
	SettingKeyAffiliateRebatePerInviteeCap        = "affiliate_rebate_per_invitee_cap"
	SettingKeyAffiliateAdminRechargeEnabled       = "affiliate_admin_recharge_enabled"
	SettingKeyRiskControlEnabled                  = "risk_control_enabled"
	SettingKeyContentModerationConfig             = "content_moderation_config"
	SettingKeyCyberSessionBlockEnabled            = "cyber_session_block_enabled"
	SettingKeyCyberPolicyUserAllowlist            = "cyber_policy_user_allowlist"
	SettingKeyCyberSessionBlockTTLSeconds         = "cyber_session_block_ttl_seconds"
	SettingKeyLoginAgreementEnabled               = "login_agreement_enabled"
	SettingKeyLoginAgreementMode                  = "login_agreement_mode"
	SettingKeyLoginAgreementUpdatedAt             = "login_agreement_updated_at"
	SettingKeyLoginAgreementDocuments             = "login_agreement_documents"

	SettingKeySMTPHost     = "smtp_host"
	SettingKeySMTPPort     = "smtp_port"
	SettingKeySMTPUsername = "smtp_username"
	SettingKeySMTPPassword = "smtp_password"
	SettingKeySMTPFrom     = "smtp_from"
	SettingKeySMTPFromName = "smtp_from_name"
	SettingKeySMTPUseTLS   = "smtp_use_tls"

	SettingKeyTurnstileEnabled   = "turnstile_enabled"
	SettingKeyTurnstileSiteKey   = "turnstile_site_key"
	SettingKeyTurnstileSecretKey = "turnstile_secret_key"

	SettingKeyTencentCaptchaEnabled        = "tencent_captcha_enabled"
	SettingKeyTencentCaptchaAppID          = "tencent_captcha_app_id"
	SettingKeyTencentCaptchaAppSecretKey   = "tencent_captcha_app_secret_key"
	SettingKeyTencentCaptchaCloudSecretID  = "tencent_captcha_cloud_secret_id"
	SettingKeyTencentCaptchaCloudSecretKey = "tencent_captcha_cloud_secret_key"
	SettingKeyTencentCaptchaRegion         = "tencent_captcha_region"

	SettingKeyAliyunCaptchaEnabled         = "aliyun_captcha_enabled"
	SettingKeyAliyunCaptchaAccessKeyID     = "aliyun_captcha_access_key_id"
	SettingKeyAliyunCaptchaAccessKeySecret = "aliyun_captcha_access_key_secret"
	SettingKeyAliyunCaptchaSceneID         = "aliyun_captcha_scene_id"
	SettingKeyAliyunCaptchaPrefix          = "aliyun_captcha_prefix"
	SettingKeyAliyunCaptchaRegion          = "aliyun_captcha_region"

	SettingKeyAPIKeyACLTrustForwardedIP = "api_key_acl_trust_forwarded_ip"
	SettingKeyForwardedClientIPHeaders  = "forwarded_client_ip_headers"
	settingKeyForwardedClientIPModeV2   = "forwarded_client_ip_mode_v2_migrated"

	SettingKeyTotpEnabled    = "totp_enabled"
	SettingKeyPasskeyEnabled = "passkey_enabled"

	SettingKeySessionBindingEnabled = "session_binding_enabled"

	SettingKeyStepUpEnabled = "step_up_enabled"

	SettingKeyPanelRateLimitSettings = "panel_rate_limit_settings"

	SettingKeyAuditLogRetentionDays = "audit_log_retention_days"

	SettingKeyLinuxDoConnectEnabled      = "linuxdo_connect_enabled"
	SettingKeyLinuxDoConnectClientID     = "linuxdo_connect_client_id"
	SettingKeyLinuxDoConnectClientSecret = "linuxdo_connect_client_secret"
	SettingKeyLinuxDoConnectRedirectURL  = "linuxdo_connect_redirect_url"

	SettingKeyDingTalkConnectEnabled                 = "dingtalk_connect_enabled"
	SettingKeyDingTalkConnectClientID                = "dingtalk_connect_client_id"
	SettingKeyDingTalkConnectClientSecret            = "dingtalk_connect_client_secret"
	SettingKeyDingTalkConnectRedirectURL             = "dingtalk_connect_redirect_url"
	SettingKeyDingTalkConnectCorpRestrictionPolicy   = "dingtalk_connect_corp_restriction_policy"
	SettingKeyDingTalkConnectInternalCorpID          = "dingtalk_connect_internal_corp_id"
	SettingKeyDingTalkConnectBypassRegistration      = "dingtalk_connect_bypass_registration"
	SettingKeyDingTalkConnectSyncCorpEmail           = "dingtalk_connect_sync_corp_email"
	SettingKeyDingTalkConnectSyncDisplayName         = "dingtalk_connect_sync_display_name"
	SettingKeyDingTalkConnectSyncDept                = "dingtalk_connect_sync_dept"
	SettingKeyDingTalkConnectSyncCorpEmailAttrKey    = "dingtalk_connect_sync_corp_email_attr_key"
	SettingKeyDingTalkConnectSyncDisplayNameAttrKey  = "dingtalk_connect_sync_display_name_attr_key"
	SettingKeyDingTalkConnectSyncDeptAttrKey         = "dingtalk_connect_sync_dept_attr_key"
	SettingKeyDingTalkConnectSyncCorpEmailAttrName   = "dingtalk_connect_sync_corp_email_attr_name"
	SettingKeyDingTalkConnectSyncDisplayNameAttrName = "dingtalk_connect_sync_display_name_attr_name"
	SettingKeyDingTalkConnectSyncDeptAttrName        = "dingtalk_connect_sync_dept_attr_name"

	SettingKeyWeChatConnectEnabled             = "wechat_connect_enabled"
	SettingKeyWeChatConnectAppID               = "wechat_connect_app_id"
	SettingKeyWeChatConnectAppSecret           = "wechat_connect_app_secret"
	SettingKeyWeChatConnectOpenAppID           = "wechat_connect_open_app_id"
	SettingKeyWeChatConnectOpenAppSecret       = "wechat_connect_open_app_secret"
	SettingKeyWeChatConnectMPAppID             = "wechat_connect_mp_app_id"
	SettingKeyWeChatConnectMPAppSecret         = "wechat_connect_mp_app_secret"
	SettingKeyWeChatConnectMobileAppID         = "wechat_connect_mobile_app_id"
	SettingKeyWeChatConnectMobileAppSecret     = "wechat_connect_mobile_app_secret"
	SettingKeyWeChatConnectOpenEnabled         = "wechat_connect_open_enabled"
	SettingKeyWeChatConnectMPEnabled           = "wechat_connect_mp_enabled"
	SettingKeyWeChatConnectMobileEnabled       = "wechat_connect_mobile_enabled"
	SettingKeyWeChatConnectMode                = "wechat_connect_mode"
	SettingKeyWeChatConnectScopes              = "wechat_connect_scopes"
	SettingKeyWeChatConnectRedirectURL         = "wechat_connect_redirect_url"
	SettingKeyWeChatConnectFrontendRedirectURL = "wechat_connect_frontend_redirect_url"

	SettingKeyOIDCConnectEnabled              = "oidc_connect_enabled"
	SettingKeyOIDCConnectProviderName         = "oidc_connect_provider_name"
	SettingKeyOIDCConnectClientID             = "oidc_connect_client_id"
	SettingKeyOIDCConnectClientSecret         = "oidc_connect_client_secret"
	SettingKeyOIDCConnectIssuerURL            = "oidc_connect_issuer_url"
	SettingKeyOIDCConnectDiscoveryURL         = "oidc_connect_discovery_url"
	SettingKeyOIDCConnectAuthorizeURL         = "oidc_connect_authorize_url"
	SettingKeyOIDCConnectTokenURL             = "oidc_connect_token_url"
	SettingKeyOIDCConnectUserInfoURL          = "oidc_connect_userinfo_url"
	SettingKeyOIDCConnectJWKSURL              = "oidc_connect_jwks_url"
	SettingKeyOIDCConnectScopes               = "oidc_connect_scopes"
	SettingKeyOIDCConnectRedirectURL          = "oidc_connect_redirect_url"
	SettingKeyOIDCConnectFrontendRedirectURL  = "oidc_connect_frontend_redirect_url"
	SettingKeyOIDCConnectTokenAuthMethod      = "oidc_connect_token_auth_method"
	SettingKeyOIDCConnectUsePKCE              = "oidc_connect_use_pkce"
	SettingKeyOIDCConnectValidateIDToken      = "oidc_connect_validate_id_token"
	SettingKeyOIDCConnectAllowedSigningAlgs   = "oidc_connect_allowed_signing_algs"
	SettingKeyOIDCConnectClockSkewSeconds     = "oidc_connect_clock_skew_seconds"
	SettingKeyOIDCConnectRequireEmailVerified = "oidc_connect_require_email_verified"
	SettingKeyOIDCConnectUserInfoEmailPath    = "oidc_connect_userinfo_email_path"
	SettingKeyOIDCConnectUserInfoIDPath       = "oidc_connect_userinfo_id_path"
	SettingKeyOIDCConnectUserInfoUsernamePath = "oidc_connect_userinfo_username_path"

	SettingKeyGitHubOAuthEnabled             = "github_oauth_enabled"
	SettingKeyGitHubOAuthClientID            = "github_oauth_client_id"
	SettingKeyGitHubOAuthClientSecret        = "github_oauth_client_secret"
	SettingKeyGitHubOAuthRedirectURL         = "github_oauth_redirect_url"
	SettingKeyGitHubOAuthFrontendRedirectURL = "github_oauth_frontend_redirect_url"
	SettingKeyGoogleOAuthEnabled             = "google_oauth_enabled"
	SettingKeyGoogleOAuthClientID            = "google_oauth_client_id"
	SettingKeyGoogleOAuthClientSecret        = "google_oauth_client_secret"
	SettingKeyGoogleOAuthRedirectURL         = "google_oauth_redirect_url"
	SettingKeyGoogleOAuthFrontendRedirectURL = "google_oauth_frontend_redirect_url"

	SettingKeySiteName                    = "site_name"
	SettingKeySiteLogo                    = "site_logo"
	SettingKeySiteSubtitle                = "site_subtitle"
	SettingKeyAPIBaseURL                  = "api_base_url"
	SettingKeyContactInfo                 = "contact_info"
	SettingKeyDocURL                      = "doc_url"
	SettingKeyHomeContent                 = "home_content"
	SettingKeyCompactHomeEnabled          = "compact_home_enabled"
	SettingKeyHideCcsImportButton         = "hide_ccs_import_button"
	SettingKeyPurchaseSubscriptionEnabled = "purchase_subscription_enabled"
	SettingKeyPurchaseSubscriptionURL     = "purchase_subscription_url"
	SettingKeyTableDefaultPageSize        = "table_default_page_size"
	SettingKeyTablePageSizeOptions        = "table_page_size_options"
	SettingKeyCustomMenuItems             = "custom_menu_items"
	SettingKeyCustomEndpoints             = "custom_endpoints"

	SettingKeyDefaultConcurrency   = "default_concurrency"
	SettingKeyDefaultBalance       = "default_balance"
	SettingKeyDefaultSubscriptions = "default_subscriptions"
	SettingKeyDefaultUserRPMLimit  = "default_user_rpm_limit"

	SettingKeyAuthSourceDefaultEmailBalance             = "auth_source_default_email_balance"
	SettingKeyAuthSourceDefaultEmailConcurrency         = "auth_source_default_email_concurrency"
	SettingKeyAuthSourceDefaultEmailSubscriptions       = "auth_source_default_email_subscriptions"
	SettingKeyAuthSourceDefaultEmailGrantOnSignup       = "auth_source_default_email_grant_on_signup"
	SettingKeyAuthSourceDefaultEmailGrantOnFirstBind    = "auth_source_default_email_grant_on_first_bind"
	SettingKeyAuthSourceDefaultLinuxDoBalance           = "auth_source_default_linuxdo_balance"
	SettingKeyAuthSourceDefaultLinuxDoConcurrency       = "auth_source_default_linuxdo_concurrency"
	SettingKeyAuthSourceDefaultLinuxDoSubscriptions     = "auth_source_default_linuxdo_subscriptions"
	SettingKeyAuthSourceDefaultLinuxDoGrantOnSignup     = "auth_source_default_linuxdo_grant_on_signup"
	SettingKeyAuthSourceDefaultLinuxDoGrantOnFirstBind  = "auth_source_default_linuxdo_grant_on_first_bind"
	SettingKeyAuthSourceDefaultOIDCBalance              = "auth_source_default_oidc_balance"
	SettingKeyAuthSourceDefaultOIDCConcurrency          = "auth_source_default_oidc_concurrency"
	SettingKeyAuthSourceDefaultOIDCSubscriptions        = "auth_source_default_oidc_subscriptions"
	SettingKeyAuthSourceDefaultOIDCGrantOnSignup        = "auth_source_default_oidc_grant_on_signup"
	SettingKeyAuthSourceDefaultOIDCGrantOnFirstBind     = "auth_source_default_oidc_grant_on_first_bind"
	SettingKeyAuthSourceDefaultWeChatBalance            = "auth_source_default_wechat_balance"
	SettingKeyAuthSourceDefaultWeChatConcurrency        = "auth_source_default_wechat_concurrency"
	SettingKeyAuthSourceDefaultWeChatSubscriptions      = "auth_source_default_wechat_subscriptions"
	SettingKeyAuthSourceDefaultWeChatGrantOnSignup      = "auth_source_default_wechat_grant_on_signup"
	SettingKeyAuthSourceDefaultWeChatGrantOnFirstBind   = "auth_source_default_wechat_grant_on_first_bind"
	SettingKeyAuthSourceDefaultGitHubBalance            = "auth_source_default_github_balance"
	SettingKeyAuthSourceDefaultGitHubConcurrency        = "auth_source_default_github_concurrency"
	SettingKeyAuthSourceDefaultGitHubSubscriptions      = "auth_source_default_github_subscriptions"
	SettingKeyAuthSourceDefaultGitHubGrantOnSignup      = "auth_source_default_github_grant_on_signup"
	SettingKeyAuthSourceDefaultGitHubGrantOnFirstBind   = "auth_source_default_github_grant_on_first_bind"
	SettingKeyAuthSourceDefaultGoogleBalance            = "auth_source_default_google_balance"
	SettingKeyAuthSourceDefaultGoogleConcurrency        = "auth_source_default_google_concurrency"
	SettingKeyAuthSourceDefaultGoogleSubscriptions      = "auth_source_default_google_subscriptions"
	SettingKeyAuthSourceDefaultGoogleGrantOnSignup      = "auth_source_default_google_grant_on_signup"
	SettingKeyAuthSourceDefaultGoogleGrantOnFirstBind   = "auth_source_default_google_grant_on_first_bind"
	SettingKeyAuthSourceDefaultDingTalkBalance          = "auth_source_default_dingtalk_balance"
	SettingKeyAuthSourceDefaultDingTalkConcurrency      = "auth_source_default_dingtalk_concurrency"
	SettingKeyAuthSourceDefaultDingTalkSubscriptions    = "auth_source_default_dingtalk_subscriptions"
	SettingKeyAuthSourceDefaultDingTalkGrantOnSignup    = "auth_source_default_dingtalk_grant_on_signup"
	SettingKeyAuthSourceDefaultDingTalkGrantOnFirstBind = "auth_source_default_dingtalk_grant_on_first_bind"
	SettingKeyForceEmailOnThirdPartySignup              = "force_email_on_third_party_signup"

	SettingKeyAdminAPIKey = "admin_api_key"

	SettingKeyGeminiQuotaPolicy = "gemini_quota_policy"

	SettingKeyEnableModelFallback      = "enable_model_fallback"
	SettingKeyFallbackModelAnthropic   = "fallback_model_anthropic"
	SettingKeyFallbackModelOpenAI      = "fallback_model_openai"
	SettingKeyFallbackModelGemini      = "fallback_model_gemini"
	SettingKeyFallbackModelAntigravity = "fallback_model_antigravity"

	SettingKeyEnableIdentityPatch = "enable_identity_patch"
	SettingKeyIdentityPatchPrompt = "identity_patch_prompt"

	SettingKeyOpsMonitoringEnabled = "ops_monitoring_enabled"

	SettingKeyOpsRealtimeMonitoringEnabled = "ops_realtime_monitoring_enabled"

	SettingKeyOpsQueryModeDefault = "ops_query_mode_default"

	SettingKeyOpsEmailNotificationConfig = "ops_email_notification_config"

	SettingKeyOpsAlertRuntimeSettings = "ops_alert_runtime_settings"

	SettingKeyOpsMetricsIntervalSeconds = "ops_metrics_interval_seconds"

	SettingKeyOpsAdvancedSettings = "ops_advanced_settings"

	SettingKeyOpsRuntimeLogConfig = "ops_runtime_log_config"

	SettingKeyChannelMonitorEnabled = "channel_monitor_enabled"

	SettingKeyChannelMonitorMode = "channel_monitor_mode"

	ChannelMonitorModeV1 = "v1"
	ChannelMonitorModeV2 = "v2"

	SettingKeyChannelMonitorDefaultIntervalSeconds = "channel_monitor_default_interval_seconds"

	SettingKeyChannelMonitorHideThroughput = "channel_monitor_hide_throughput"

	SettingKeyChannelMonitorShowQuota       = "channel_monitor_show_quota"
	SettingKeyChannelMonitorHideUserRanking = "channel_monitor_hide_user_ranking"

	SettingKeyGrokDefaultTextModel = "grok_default_text_model"

	SettingKeyGrokCrossClientModelMapEnabled = "grok_cross_client_model_map_enabled"

	SettingKeyGrokDefaultBaseURLMode = "grok_default_base_url_mode"

	SettingKeyAvailableChannelsEnabled = "available_channels_enabled"

	SettingKeySubscriptionEnabled = "subscription_enabled"

	SettingKeyModelPlazaEnabled = "model_plaza_enabled"

	SettingKeyModelPlazaRequireAuth = "model_plaza_require_auth"

	SettingKeyModelPlazaDescription = "model_plaza_description"

	SettingKeyPluginManagementEnabled = "plugin_management_enabled"

	SettingKeyUpstreamBillingProbeSettings = "upstream_billing_probe_settings"

	SettingKeyOllamaCloudUsageSettings = "ollama_cloud_usage_settings"

	SettingKeyOpenCodeGoUsageSettings = "opencode_go_usage_settings"

	SettingKeyOverloadCooldownSettings = "overload_cooldown_settings"

	SettingKeyRateLimit429CooldownSettings                 = "rate_limit_429_cooldown_settings"
	SettingKeyOpenAIImagesOAuthUnavailableCooldownSettings = "openai_images_oauth_unavailable_cooldown_settings"
	SettingKeyOpenAIAPIKeyHealthBreakerSettings            = "openai_apikey_health_breaker_settings"

	SettingKeyStreamTimeoutSettings = "stream_timeout_settings"

	SettingKeyRectifierSettings = "rectifier_settings"

	SettingKeyBetaPolicySettings = "beta_policy_settings"

	SettingKeyOpenAIFastPolicySettings = "openai_fast_policy_settings"

	SettingKeyMinClaudeCodeVersion                   = "min_claude_code_version"
	SettingKeyMinCodexVersion                        = "min_codex_version"
	SettingKeyMaxCodexVersion                        = "max_codex_version"
	SettingKeyCodexCLIOnlyBlacklist                  = "codex_cli_only_blacklist"
	SettingKeyCodexCLIOnlyWhitelist                  = "codex_cli_only_whitelist"
	SettingKeyCodexCLIOnlyAllowAppServerClients      = "codex_cli_only_allow_app_server_clients"
	SettingKeyCodexCLIOnlyAllowBodyEngineFingerprint = "codex_cli_only_allow_body_engine_fingerprint"
	SettingKeyCodexCLIOnlyEngineFingerprintSignals   = "codex_cli_only_engine_fingerprint_signals"

	SettingKeyMaxClaudeCodeVersion = "max_claude_code_version"

	SettingKeyAllowUngroupedKeyScheduling                        = "allow_ungrouped_key_scheduling"
	SettingKeySimpleModeCrossGroupFallbackEnabled                = "simple_mode_cross_group_fallback_enabled"
	SettingKeyOpenAILowUpstreamRatePriorityEnabled               = "openai_low_upstream_rate_priority_enabled"
	SettingKeyOpenAIOAuthSchedulingRateMultiplier                = "openai_oauth_scheduling_rate_multiplier"
	SettingKeyOpenAIAdvancedSchedulerStickyWeightedEnabled       = "openai_advanced_scheduler_sticky_weighted_enabled"
	SettingKeyOpenAIAdvancedSchedulerSubscriptionPriorityEnabled = "openai_advanced_scheduler_subscription_priority_enabled"
	SettingKeyOpenAIAdvancedSchedulerLBTopK                      = "openai_advanced_scheduler_lb_top_k"
	SettingKeyOpenAIAdvancedSchedulerWeightPriority              = "openai_advanced_scheduler_weight_priority"
	SettingKeyOpenAIAdvancedSchedulerWeightLoad                  = "openai_advanced_scheduler_weight_load"
	SettingKeyOpenAIAdvancedSchedulerWeightQueue                 = "openai_advanced_scheduler_weight_queue"
	SettingKeyOpenAIAdvancedSchedulerWeightErrorRate             = "openai_advanced_scheduler_weight_error_rate"
	SettingKeyOpenAIAdvancedSchedulerWeightTTFT                  = "openai_advanced_scheduler_weight_ttft"
	SettingKeyOpenAIAdvancedSchedulerWeightReset                 = "openai_advanced_scheduler_weight_reset"
	SettingKeyOpenAIAdvancedSchedulerWeightQuotaHeadroom         = "openai_advanced_scheduler_weight_quota_headroom"
	SettingKeyOpenAIAdvancedSchedulerWeightUpstreamCost          = "openai_advanced_scheduler_weight_upstream_cost"
	SettingKeyOpenAIAdvancedSchedulerWeightPreviousResponse      = "openai_advanced_scheduler_weight_previous_response"
	SettingKeyOpenAIAdvancedSchedulerWeightSessionSticky         = "openai_advanced_scheduler_weight_session_sticky"

	SettingKeyBackendModeEnabled = "backend_mode_enabled"

	SettingKeyOpenAITTFTMode                         = "openai_ttft_mode"
	OpenAITTFTModeSemantic                           = "semantic"
	OpenAITTFTModeVisible                            = "visible"
	SettingKeyEnableFingerprintUnification           = "enable_fingerprint_unification"
	SettingKeyEnableMetadataPassthrough              = "enable_metadata_passthrough"
	SettingKeyEnableCCHSigning                       = "enable_cch_signing"
	SettingKeyEnableClaudeOAuthSystemPromptInjection = "enable_claude_oauth_system_prompt_injection"
	SettingKeyClaudeOAuthSystemPrompt                = "claude_oauth_system_prompt"
	SettingKeyClaudeOAuthSystemPromptBlocks          = "claude_oauth_system_prompt_blocks"
	SettingKeyEnableAnthropicCacheTTL1hInjection     = "enable_anthropic_cache_ttl_1h_injection"
	SettingKeyEnableClientDatelineNormalization      = "enable_client_dateline_normalization"
	SettingKeyRewriteMessageCacheControl             = "rewrite_message_cache_control"
	SettingKeyAntigravityUserAgentVersion            = "antigravity_user_agent_version"
	SettingKeyOpenAICodexUserAgent                   = "openai_codex_user_agent"
	SettingKeyOpenAICodexClientVersion               = "openai_codex_client_version"
	SettingKeyOpenAICodexClientVersionSynced         = "openai_codex_client_version_synced"
	SettingKeyOpenAICodexVersionAutoSyncEnabled      = "openai_codex_version_auto_sync_enabled"
	SettingKeyClaudeCodeClientVersion                = "claude_code_client_version"
	SettingKeyClaudeCodeClientVersionSynced          = "claude_code_client_version_synced"
	SettingKeyClaudeCodeVersionAutoSyncEnabled       = "claude_code_version_auto_sync_enabled"
	SettingKeyOpenAIAllowClaudeCodeCodexPlugin       = "openai_allow_claude_code_codex_plugin"

	SettingKeyBalanceLowNotifyEnabled     = "balance_low_notify_enabled"
	SettingKeyBalanceLowNotifyThreshold   = "balance_low_notify_threshold"
	SettingKeyBalanceLowNotifyRechargeURL = "balance_low_notify_recharge_url"

	SettingKeySubscriptionExpiryNotifyEnabled = "subscription_expiry_notify_enabled"

	SettingKeyAccountQuotaNotifyEnabled = "account_quota_notify_enabled"
	SettingKeyAccountQuotaNotifyEmails  = "account_quota_notify_emails"

	SettingKeyWebSearchEmulationConfig = "web_search_emulation_config"
)

const SettingKeyDefaultPlatformQuotas = "default_platform_quotas"

const SettingKeyAccountSchedulingThresholds = "account_scheduling_thresholds"

func SettingKeyAuthSourcePlatformQuotas(source string) string {
	return fmt.Sprintf("auth_source_default_%s_platform_quotas", source)
}

const (
	QuotaDimensionGlobal = "global"
	QuotaDimensionSpark  = "spark"
)

const AdminAPIKeyPrefix = "admin-"

const SettingKeyAllowUserViewErrorRequests = "allow_user_view_error_requests"
