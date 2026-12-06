package store

import (
	"context"
	"testing"

	"github.com/Labquorum/labquorum-indexer/internal/models"
)

func TestMemoryStoreSearchAndFilters(t *testing.T) {
	st := NewMemoryStore()
	ctx := context.Background()

	c1 := "GCLAIMANT1"
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:           1,
		Sponsor:      "GSPONSOR_A",
		Title:        "Raft Consensus Replication",
		ArtifactHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Domain:       "CS_SYS",
		Status:       "Open",
	})
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:           2,
		Sponsor:      "GSPONSOR_B",
		Title:        "CRISPR Assay Protocol",
		ArtifactHash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Domain:       "BIOMED",
		Status:       "Claimed",
		Claimant:     &c1,
	})
	_ = st.UpsertMetadata(ctx, models.BountyMetadata{
		ArtifactHash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		DOI:          "10.1038/s41586-026-0001",
		RepoURL:      "https://github.com/lab/crispr-rep",
		Summary:      "Off-target validation suite",
	})

	// Empty query returns all bounties sorted descending by ID
	all, err := st.SearchBounties(ctx, "   ", BountyFilter{})
	if err != nil {
		t.Fatalf("SearchBounties empty query: %v", err)
	}
	if len(all) != 2 || all[0].ID != 2 || all[1].ID != 1 {
		t.Fatalf("unexpected empty-query results: %+v", all)
	}

	// Sponsor filter narrows results cleanly even with empty query
	bySponsor, err := st.SearchBounties(ctx, "", BountyFilter{Sponsor: "GSPONSOR_A"})
	if err != nil {
		t.Fatalf("SearchBounties sponsor filter: %v", err)
	}
	if len(bySponsor) != 1 || bySponsor[0].ID != 1 {
		t.Fatalf("expected only bounty #1 for GSPONSOR_A, got %+v", bySponsor)
	}

	// Query matches metadata DOI and summary alongside claimant filter
	byMeta, err := st.SearchBounties(ctx, "10.1038/s41586", BountyFilter{Claimant: c1})
	if err != nil {
		t.Fatalf("SearchBounties DOI + claimant: %v", err)
	}
	if len(byMeta) != 1 || byMeta[0].ID != 2 {
		t.Fatalf("expected bounty #2 via metadata DOI, got %+v", byMeta)
	}

	// Certificate filtering & ordering
	_ = st.UpsertCertificate(ctx, models.Certificate{CertID: 1, BountyID: 1, ArtifactHash: "aaaa", Domain: "CS_SYS"})
	_ = st.UpsertCertificate(ctx, models.Certificate{CertID: 2, BountyID: 2, ArtifactHash: "bbbb", Domain: "BIOMED"})
	bioCerts, err := st.ListCertificates(ctx, CertificateFilter{Domain: "BIOMED"})
	if err != nil {
		t.Fatalf("ListCertificates: %v", err)
	}
	if len(bioCerts) != 1 || bioCerts[0].CertID != 2 {
		t.Fatalf("expected cert #2 for BIOMED, got %+v", bioCerts)
	}

	// Reviewer votes & commitments lifecycle
	_ = st.UpsertVote(ctx, models.VerdictVote{BountyID: 1, Reviewer: "GREV1", Verdict: "Reproduced", CastAt: 100})
	_ = st.UpsertVote(ctx, models.VerdictVote{BountyID: 2, Reviewer: "GREV1", Verdict: "Inconclusive", CastAt: 200})
	_ = st.UpsertCommitment(ctx, models.VerdictCommitment{BountyID: 2, Reviewer: "GREV2", Commitment: "deadbeef", CommittedAt: 205})

	revVotes, err := st.ListVotesByReviewer(ctx, "GREV1")
	if err != nil {
		t.Fatalf("ListVotesByReviewer: %v", err)
	}
	if len(revVotes) != 2 || revVotes[0].BountyID != 2 {
		t.Fatalf("expected 2 votes descending by CastAt, got %+v", revVotes)
	}

	// ClearVotes removes both votes and pending commitments for bounty #2
	if err := st.ClearVotes(ctx, 2); err != nil {
		t.Fatalf("ClearVotes: %v", err)
	}
	if remVotes, _ := st.GetVotes(ctx, 2); len(remVotes) != 0 {
		t.Fatalf("expected votes cleared for bounty #2, got %+v", remVotes)
	}
	if remCommits, _ := st.GetCommitments(ctx, 2); len(remCommits) != 0 {
		t.Fatalf("expected commitments cleared for bounty #2, got %+v", remCommits)
	}
}
