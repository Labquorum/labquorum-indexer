package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Port                        string
	DatabaseURL                 string
	SorobanRPCURL               string
	HorizonURL                  string
	NetworkPassphrase           string
	ReviewerRegistryContract    string
	ReplicationRegistryContract string
	BountyEscrowContract        string
	TestFaucetContract          string
	StartLedger                 uint64
	PollInterval                time.Duration
	AllowedOrigins              string
	PostRateLimitPerMin         int
	TrustProxyHeaders           bool
	// PublicAppURL is the web app's base URL (e.g. https://app.example.org).
	// When set, Atom feed entries link to app pages instead of API resources.
	PublicAppURL string
}

func Load() Config {
	startLedger, _ := strconv.ParseUint(getEnv("START_LEDGER", "0"), 10, 64)
	pollSec, err := strconv.Atoi(getEnv("POLL_INTERVAL_SECONDS", "5"))
	if err != nil || pollSec < 1 {
		pollSec = 5
	}
	postRate, err := strconv.Atoi(getEnv("POST_RATE_LIMIT_PER_MIN", "30"))
	if err != nil || postRate < 1 {
		postRate = 30
	}
	trustProxy, _ := strconv.ParseBool(getEnv("TRUST_PROXY_HEADERS", "false"))

	return Config{
		Port:                        getEnv("PORT", "8080"),
		DatabaseURL:                 os.Getenv("DATABASE_URL"),
		SorobanRPCURL:               getEnv("SOROBAN_RPC_URL", "https://soroban-testnet.stellar.org"),
		HorizonURL:                  getEnv("HORIZON_URL", "https://horizon-testnet.stellar.org"),
		NetworkPassphrase:           getEnv("STELLAR_NETWORK_PASSPHRASE", "Test SDF Network ; September 2015"),
		ReviewerRegistryContract:    os.Getenv("REVIEWER_REGISTRY_CONTRACT_ID"),
		ReplicationRegistryContract: os.Getenv("REPLICATION_REGISTRY_CONTRACT_ID"),
		BountyEscrowContract:        os.Getenv("BOUNTY_ESCROW_CONTRACT_ID"),
		TestFaucetContract:          os.Getenv("TEST_FAUCET_CONTRACT_ID"),
		StartLedger:                 startLedger,
		PollInterval:                time.Duration(pollSec) * time.Second,
		AllowedOrigins:              getEnv("ALLOWED_ORIGINS", "*"),
		PostRateLimitPerMin:         postRate,
		TrustProxyHeaders:           trustProxy,
		PublicAppURL:                strings.TrimRight(strings.TrimSpace(os.Getenv("PUBLIC_APP_URL")), "/"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
