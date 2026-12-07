package config

import (
	"testing"
	"time"
)

func TestConfigLoadDefaults(t *testing.T) {
	for _, k := range []string{
		"PORT",
		"DATABASE_URL",
		"SOROBAN_RPC_URL",
		"START_LEDGER",
		"POLL_INTERVAL_SECONDS",
		"ALLOWED_ORIGINS",
		"POST_RATE_LIMIT_PER_MIN",
		"TRUST_PROXY_HEADERS",
		"PUBLIC_APP_URL",
	} {
		t.Setenv(k, "")
	}

	cfg := Load()
	if cfg.Port != "8080" {
		t.Fatalf("expected default port 8080, got %q", cfg.Port)
	}
	if cfg.PollInterval != 5*time.Second {
		t.Fatalf("expected default PollInterval 5s, got %v", cfg.PollInterval)
	}
	if cfg.PostRateLimitPerMin != 30 {
		t.Fatalf("expected default PostRateLimitPerMin 30, got %d", cfg.PostRateLimitPerMin)
	}
	if cfg.TrustProxyHeaders {
		t.Fatal("expected default TrustProxyHeaders false")
	}
	if cfg.AllowedOrigins != "*" {
		t.Fatalf("expected default AllowedOrigins *, got %q", cfg.AllowedOrigins)
	}
	if cfg.PublicAppURL != "" {
		t.Fatalf("expected empty PublicAppURL, got %q", cfg.PublicAppURL)
	}
	t.Setenv("PUBLIC_APP_URL", " https://app.example.org/ ")
	if got := Load().PublicAppURL; got != "https://app.example.org" {
		t.Fatalf("expected trimmed PublicAppURL, got %q", got)
	}
}

func TestConfigLoadOverridesAndGuards(t *testing.T) {
	t.Setenv("PORT", "9091")
	t.Setenv("START_LEDGER", "123456")
	t.Setenv("POLL_INTERVAL_SECONDS", "15")
	t.Setenv("POST_RATE_LIMIT_PER_MIN", "75")
	t.Setenv("TRUST_PROXY_HEADERS", "true")
	t.Setenv("ALLOWED_ORIGINS", "https://labquorum.org")

	cfg := Load()
	if cfg.Port != "9091" || cfg.StartLedger != 123456 {
		t.Fatalf("unexpected port/startLedger: %+v", cfg)
	}
	if cfg.PollInterval != 15*time.Second || cfg.PostRateLimitPerMin != 75 {
		t.Fatalf("unexpected poll/rate limits: %+v", cfg)
	}
	if !cfg.TrustProxyHeaders || cfg.AllowedOrigins != "https://labquorum.org" {
		t.Fatalf("unexpected proxy/cors settings: %+v", cfg)
	}

	// Non-positive poll interval or rate limit safely falls back to defaults
	t.Setenv("POLL_INTERVAL_SECONDS", "0")
	t.Setenv("POST_RATE_LIMIT_PER_MIN", "-5")
	fallbackCfg := Load()
	if fallbackCfg.PollInterval != 5*time.Second || fallbackCfg.PostRateLimitPerMin != 30 {
		t.Fatalf("expected positive fallbacks, got %+v", fallbackCfg)
	}
}
