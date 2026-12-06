package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Labquorum/labquorum-indexer/internal/config"
	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

func TestAPIRoutes(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:             1,
		Sponsor:        "GSPONSOR",
		Title:          "TLA+ Raft Spec",
		ArtifactHash:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Domain:         "CS_SYS",
		RewardAmount:   100_0000000,
		ReviewerPool:   20_0000000,
		RequiredQuorum: 2,
		Status:         "Open",
	})
	_ = st.UpsertReviewer(ctx, models.Reviewer{
		Address: "GREV1",
		Domain:  "CS_SYS",
		Active:  true,
	})

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/stats")
	if err != nil {
		t.Fatalf("GET stats: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	var stats models.ProtocolStats
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats.TotalBounties != 1 || stats.ActiveReviewers != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	metaBody := bytes.NewBufferString(`{"artifact_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","doi":"10.1145/12345","repo_url":"https://github.com/org/repo","summary":"Raft lab"}`)
	mResp, err := http.Post(ts.URL+"/api/v1/bounties/metadata", "application/json", metaBody)
	if err != nil {
		t.Fatalf("POST metadata: %v", err)
	}
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", mResp.StatusCode)
	}

	dResp, err := http.Get(ts.URL + "/api/v1/bounties/1")
	if err != nil {
		t.Fatalf("GET bounty 1: %v", err)
	}
	defer dResp.Body.Close()
	
	searchResp, err := http.Get(ts.URL + "/api/v1/bounties/search?q=Raft")
	if err != nil {
		t.Fatalf("GET search: %v", err)
	}
	defer searchResp.Body.Close()
	if searchResp.StatusCode != http.StatusOK {
		t.Fatalf("search status %d", searchResp.StatusCode)
	}
	var searchRes struct {
		Bounties []models.Bounty `json:"bounties"`
		Total    int             `json:"total"`
	}
	if err := json.NewDecoder(searchResp.Body).Decode(&searchRes); err != nil {
		t.Fatalf("decode search: %v", err)
	}
	if searchRes.Total != 1 || len(searchRes.Bounties) != 1 || searchRes.Bounties[0].Title != "TLA+ Raft Spec" {
		t.Fatalf("unexpected search results: %+v", searchRes)
	}

	var detail models.BountyDetail
	if err := json.NewDecoder(dResp.Body).Decode(&detail); err != nil {
		t.Fatalf("decode detail: %v", err)
	}
	if detail.Metadata == nil || detail.Metadata.DOI != "10.1145/12345" {
		t.Fatalf("missing attached metadata: %+v", detail.Metadata)
	}

	_ = st.UpsertCertificate(ctx, models.Certificate{
		CertID:       1,
		BountyID:     1,
		ArtifactHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Domain:       "CS_SYS",
		Replicator:   "GREP1",
		Outcome:      "Reproduced",
		QuorumVotes:  2,
	})
	fResp, err := http.Get(ts.URL + "/api/v1/certificates/feed.json")
	if err != nil {
		t.Fatalf("GET feed.json: %v", err)
	}
	defer fResp.Body.Close()
	if fResp.StatusCode != http.StatusOK {
		t.Fatalf("feed status %d", fResp.StatusCode)
	}
	var feed struct {
		Items []models.Certificate `json:"items"`
	}
	if err := json.NewDecoder(fResp.Body).Decode(&feed); err != nil {
		t.Fatalf("decode feed: %v", err)
	}
	if len(feed.Items) != 1 || feed.Items[0].CertID != 1 {
		t.Fatalf("unexpected feed items: %+v", feed.Items)
	}
}
