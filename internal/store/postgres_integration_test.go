//go:build integration

package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/migrations"
)

func TestPostgresStoreIntegration(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = os.Getenv("DATABASE_URL")
	}
	if dbURL == "" {
		t.Skip("set TEST_DATABASE_URL or DATABASE_URL to run PostgreSQL integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pg, err := NewPostgresStore(ctx, dbURL)
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	defer pg.Close()

	if err := pg.Migrate(ctx, migrations.InitSQL); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	// Clean tables for deterministic isolated assertions
	if _, err := pg.pool.Exec(ctx, `TRUNCATE verdict_commitments, verdict_votes, certificates, bounties, reviewers, bounty_metadata, domain_stewards RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}

	if err := pg.UpsertReviewer(ctx, models.Reviewer{
		Address:         "GREV_PG_1",
		Domain:          "CS_SYS",
		AffiliationHash: "1111111111111111111111111111111111111111111111111111111111111111",
		Active:          true,
		RegisteredAt:    100,
	}); err != nil {
		t.Fatalf("UpsertReviewer: %v", err)
	}
	if err := pg.IncrementReviewerStats(ctx, "GREV_PG_1", true); err != nil {
		t.Fatalf("IncrementReviewerStats: %v", err)
	}

	b := models.Bounty{
		ID:             1,
		Sponsor:        "GSPONSOR_PG",
		Title:          "Postgres Integration Bounty",
		ArtifactHash:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		RubricURI:      "ipfs://rubric-pg",
		Domain:         "CS_SYS",
		RewardAmount:   100_0000000,
		ReviewerPool:   20_0000000,
		RequiredQuorum: 2,
		ClaimDeadline:  2_000_000_000,
		Status:         "Submitted",
		ClaimBondHeld:  10_0000000,
		CreatedAt:      100,
	}
	if err := pg.UpsertBounty(ctx, b); err != nil {
		t.Fatalf("UpsertBounty: %v", err)
	}

	got, err := pg.GetBounty(ctx, 1)
	if err != nil || got.Title != "Postgres Integration Bounty" {
		t.Fatalf("GetBounty failed: got=%+v err=%v", got, err)
	}

	if err := pg.UpsertVote(ctx, models.VerdictVote{
		BountyID:  1,
		Reviewer:  "GREV_PG_1",
		Verdict:   "Inconclusive",
		NotesHash: "2222222222222222222222222222222222222222222222222222222222222222",
		CastAt:    200,
	}); err != nil {
		t.Fatalf("UpsertVote: %v", err)
	}
	if err := pg.UpsertCommitment(ctx, models.VerdictCommitment{
		BountyID:    1,
		Reviewer:    "GREV_PG_2",
		Commitment:  "3333333333333333333333333333333333333333333333333333333333333333",
		CommittedAt: 205,
	}); err != nil {
		t.Fatalf("UpsertCommitment: %v", err)
	}

	if err := pg.ClearVotes(ctx, 1); err != nil {
		t.Fatalf("ClearVotes: %v", err)
	}
	if votes, err := pg.GetVotes(ctx, 1); err != nil || len(votes) != 0 {
		t.Fatalf("expected 0 votes after ClearVotes, got=%+v err=%v", votes, err)
	}
	if commits, err := pg.GetCommitments(ctx, 1); err != nil || len(commits) != 0 {
		t.Fatalf("expected 0 commitments after ClearVotes, got=%+v err=%v", commits, err)
	}

	stats, err := pg.GetStats(ctx)
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if stats.TotalBounties != 1 || stats.ActiveReviewers != 1 || stats.TotalEscrowed != 130_0000000 {
		t.Fatalf("unexpected GetStats result: %+v", stats)
	}
}

// TestPostgresCertificatesChallengesActivity covers the certificate, challenge,
// activity, metadata, steward and search queries against a real database.
func TestPostgresCertificatesChallengesActivity(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = os.Getenv("DATABASE_URL")
	}
	if dbURL == "" {
		t.Skip("set TEST_DATABASE_URL or DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pg, err := NewPostgresStore(ctx, dbURL)
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	defer pg.Close()
	if err := pg.Migrate(ctx, migrations.InitSQL); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	// Running the migration twice must be harmless.
	if err := pg.Migrate(ctx, migrations.InitSQL); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if _, err := pg.pool.Exec(ctx, `TRUNCATE verdict_commitments, verdict_votes, certificates, bounties, reviewers,
		bounty_metadata, domain_stewards, certificate_challenges, activity_events RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}

	hash := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	claimant := "GREP_PG"
	for _, b := range []models.Bounty{
		{ID: 1, Sponsor: "GSPON_PG", Title: "Raft safety proof", ArtifactHash: hash, Domain: "CS_SYS", RewardAmount: 50_0000000, ReviewerPool: 10_0000000, RequiredQuorum: 2, Status: "Finalized", Claimant: &claimant, CreatedAt: 10},
		{ID: 2, Sponsor: "GSPON_PG", Title: "CRISPR off-target screen", ArtifactHash: "cc" + hash[2:], Domain: "BIOMED", RewardAmount: 30_0000000, RequiredQuorum: 2, Status: "Open", CreatedAt: 20},
	} {
		if err := pg.UpsertBounty(ctx, b); err != nil {
			t.Fatalf("UpsertBounty %d: %v", b.ID, err)
		}
	}
	if res, err := pg.SearchBounties(ctx, "raft", BountyFilter{}); err != nil || len(res) != 1 || res[0].ID != 1 {
		t.Fatalf("SearchBounties: %+v %v", res, err)
	}
	if res, err := pg.ListBounties(ctx, BountyFilter{Status: "Open", Sponsor: "GSPON_PG"}); err != nil || len(res) != 1 || res[0].ID != 2 {
		t.Fatalf("ListBounties filter: %+v %v", res, err)
	}

	if err := pg.UpsertCertificate(ctx, models.Certificate{
		CertID: 1, BountyID: 1, ArtifactHash: hash, ReportHash: hash, ReportURI: "ipfs://r",
		Domain: "CS_SYS", Replicator: claimant, Outcome: "Reproduced", QuorumVotes: 2, IssuedAt: 30,
	}); err != nil {
		t.Fatalf("UpsertCertificate: %v", err)
	}
	if certs, err := pg.ListCertificates(ctx, CertificateFilter{ArtifactHash: hash}); err != nil || len(certs) != 1 {
		t.Fatalf("ListCertificates by artifact: %+v %v", certs, err)
	}

	// Challenge lifecycle: open, list with filters, resolve upheld, dispute the certificate.
	if err := pg.UpsertChallenge(ctx, models.CertificateChallenge{ChallengeID: 1, CertID: 1, Challenger: "GCHAL_PG", EvidenceHash: hash, EvidenceURI: "ipfs://e", OpenedAt: 40, Status: "Open", BondAmount: 50_000_000}); err != nil {
		t.Fatalf("UpsertChallenge: %v", err)
	}
	if open, err := pg.ListChallenges(ctx, ChallengeFilter{CertID: 1, Status: "open"}); err != nil || len(open) != 1 {
		t.Fatalf("ListChallenges open: %+v %v", open, err)
	}
	if err := pg.ResolveChallenge(ctx, 1, true, "GSTEWARD_PG", 50); err != nil {
		t.Fatalf("ResolveChallenge: %v", err)
	}
	if err := pg.SetCertificateDisputed(ctx, 1, true); err != nil {
		t.Fatalf("SetCertificateDisputed: %v", err)
	}
	c, err := pg.GetChallenge(ctx, 1)
	if err != nil || c.Status != "Upheld" || c.Resolver == nil || *c.Resolver != "GSTEWARD_PG" || c.ResolvedAt != 50 {
		t.Fatalf("GetChallenge after resolve: %+v %v", c, err)
	}
	if err := pg.SettleChallengeBond(ctx, 1, "GCHAL_PG"); err != nil {
		t.Fatalf("SettleChallengeBond: %v", err)
	}
	if c, err := pg.GetChallenge(ctx, 1); err != nil || c.BondAmount != 50_000_000 || c.BondRecipient == nil || *c.BondRecipient != "GCHAL_PG" {
		t.Fatalf("challenge bond round-trip: %+v %v", c, err)
	}
	if err := pg.SettleChallengeBond(ctx, 99, "GX"); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound settling missing challenge, got %v", err)
	}
	if _, err := pg.GetChallenge(ctx, 99); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound for missing challenge, got %v", err)
	}
	disputed := true
	if certs, err := pg.ListCertificates(ctx, CertificateFilter{Disputed: &disputed}); err != nil || len(certs) != 1 {
		t.Fatalf("ListCertificates disputed: %+v %v", certs, err)
	}
	stats, err := pg.GetStats(ctx)
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if stats.TotalChallenges != 1 || stats.UpheldChallenges != 1 || stats.OpenChallenges != 0 || stats.DisputedCertificates != 1 {
		t.Fatalf("unexpected challenge stats: %+v", stats)
	}

	// Activity: idempotent insert, filters, ordering and paging.
	b1, b2, c1 := int64(1), int64(2), int64(1)
	events := []models.ActivityEvent{
		{ID: "0000000010-0001", Ledger: 10, At: 100, Kind: "bounty_created", BountyID: &b1, Actor: "GSPON_PG", Domain: "CS_SYS", Amount: 50_0000000},
		{ID: "0000000020-0001", Ledger: 20, At: 200, Kind: "bounty_created", BountyID: &b2, Actor: "GSPON_PG", Domain: "BIOMED", Amount: 30_0000000},
		{ID: "0000000030-0001", Ledger: 30, At: 300, Kind: "certificate_minted", BountyID: &b1, CertID: &c1, Actor: claimant, Detail: "Reproduced"},
	}
	for _, e := range append(events, events[0]) {
		if err := pg.RecordActivity(ctx, e); err != nil {
			t.Fatalf("RecordActivity %s: %v", e.ID, err)
		}
	}
	all, total, err := pg.ListActivity(ctx, ActivityFilter{})
	if err != nil || total != 3 || len(all) != 3 || all[0].Kind != "certificate_minted" || all[0].CertID == nil || *all[0].CertID != 1 {
		t.Fatalf("ListActivity all: total=%d %+v %v", total, all, err)
	}
	if all[2].BountyID == nil || *all[2].BountyID != 1 || all[2].ChallengeID != nil || all[2].Amount != 50_0000000 {
		t.Fatalf("ListActivity nullable columns round-trip: %+v", all[2])
	}
	page, total, err := pg.ListActivity(ctx, ActivityFilter{Actor: "GSPON_PG", Kind: "bounty_created", Limit: 1, Offset: 1})
	if err != nil || total != 2 || len(page) != 1 || page[0].ID != "0000000010-0001" {
		t.Fatalf("ListActivity paged: total=%d %+v %v", total, page, err)
	}
	if byBounty, total, err := pg.ListActivity(ctx, ActivityFilter{BountyID: 1}); err != nil || total != 2 || len(byBounty) != 2 {
		t.Fatalf("ListActivity by bounty: total=%d %+v %v", total, byBounty, err)
	}
	if byCert, total, err := pg.ListActivity(ctx, ActivityFilter{CertID: 1}); err != nil || total != 1 || len(byCert) != 1 {
		t.Fatalf("ListActivity by cert: total=%d %+v %v", total, byCert, err)
	}

	// Metadata, stewards and domain summaries.
	if err := pg.UpsertMetadata(ctx, models.BountyMetadata{ArtifactHash: hash, DOI: "10.1/x", RepoURL: "https://example.org/r", Summary: "s"}); err != nil {
		t.Fatalf("UpsertMetadata: %v", err)
	}
	if m, err := pg.GetMetadata(ctx, hash); err != nil || m.DOI != "10.1/x" {
		t.Fatalf("GetMetadata: %+v %v", m, err)
	}
	if err := pg.SetDomainSteward(ctx, "BIOMED", "GSTEWARD_PG", 60); err != nil {
		t.Fatalf("SetDomainSteward: %v", err)
	}
	if stewards, err := pg.ListDomainStewards(ctx); err != nil || len(stewards) != 1 || stewards[0].Steward != "GSTEWARD_PG" {
		t.Fatalf("ListDomainStewards: %+v %v", stewards, err)
	}
	summaries, err := pg.ListDomainSummaries(ctx)
	if err != nil || len(summaries) != 2 {
		t.Fatalf("ListDomainSummaries: %+v %v", summaries, err)
	}
}
