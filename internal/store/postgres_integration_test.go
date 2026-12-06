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
