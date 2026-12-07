package api

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Labquorum/labquorum-indexer/internal/config"
	"github.com/Labquorum/labquorum-indexer/internal/indexer"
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
	metrics := &indexer.SyncMetrics{}
	metrics.IncSyncRuns()
	metrics.IncEventsIndexed(3)
	srv.SetMetrics(metrics)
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

	// Verify pagination, artifact verification, reviewers, and health endpoints
	hResp, err := http.Get(ts.URL + "/health")
	if err != nil || hResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health failed: %v", err)
	}
	hResp.Body.Close()

	bListResp, err := http.Get(ts.URL + "/api/v1/bounties?limit=1&offset=0")
	if err != nil || bListResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/bounties failed: %v", err)
	}
	var bList struct {
		Bounties []models.Bounty `json:"bounties"`
		Total    int             `json:"total"`
	}
	_ = json.NewDecoder(bListResp.Body).Decode(&bList)
	bListResp.Body.Close()
	if bList.Total != 1 || len(bList.Bounties) != 1 {
		t.Fatalf("unexpected bounty list: %+v", bList)
	}

	vResp, err := http.Post(ts.URL+"/api/v1/verify-artifact", "application/json", bytes.NewBufferString(`{"content":"raft-spec"}`))
	if err != nil || vResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/verify-artifact failed: %v", err)
	}
	var vOut struct {
		SHA256 string `json:"sha256"`
	}
	_ = json.NewDecoder(vResp.Body).Decode(&vOut)
	vResp.Body.Close()
	if len(vOut.SHA256) != 64 {
		t.Fatalf("expected 64-char sha256, got %q", vOut.SHA256)
	}

	rResp, err := http.Get(ts.URL + "/api/v1/reviewers?domain=CS_SYS&active=true")
	if err != nil || rResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/reviewers failed: %v", err)
	}
	rResp.Body.Close()

	// Search bounties by DOI, title, and unmatched query
	for _, tc := range []struct {
		url      string
		wantLen  int
		wantName string
	}{
		{ts.URL + "/api/v1/bounties/search?q=10.1145", 1, "DOI match"},
		{ts.URL + "/api/v1/bounties/search?q=raft&domain=CS_SYS", 1, "title+domain match"},
		{ts.URL + "/api/v1/bounties/search?q=nonexistent-paper", 0, "miss"},
	} {
		sResp, err := http.Get(tc.url)
		if err != nil || sResp.StatusCode != http.StatusOK {
			t.Fatalf("%s failed: %v", tc.wantName, err)
		}
		var sOut struct {
			Bounties []models.Bounty `json:"bounties"`
			Total    int             `json:"total"`
		}
		_ = json.NewDecoder(sResp.Body).Decode(&sOut)
		sResp.Body.Close()
		if sOut.Total != tc.wantLen || len(sOut.Bounties) != tc.wantLen {
			t.Fatalf("%s expected %d results, got %+v", tc.wantName, tc.wantLen, sOut)
		}
	}

	_ = st.SetDomainSteward(ctx, "CS_SYS", "GSTEWARD1", 1000)
	stResp, err := http.Get(ts.URL + "/api/v1/stewards")
	if err != nil || stResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/stewards failed: %v", err)
	}
	var stOut struct {
		Stewards []models.DomainSteward `json:"stewards"`
	}
	_ = json.NewDecoder(stResp.Body).Decode(&stOut)
	stResp.Body.Close()
	if len(stOut.Stewards) != 1 || stOut.Stewards[0].Steward != "GSTEWARD1" {
		t.Fatalf("unexpected stewards response: %+v", stOut)
	}

	// Verify Prometheus /metrics exposition
	mPromResp, err := http.Get(ts.URL + "/metrics")
	if err != nil || mPromResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	mBody, _ := io.ReadAll(mPromResp.Body)
	mPromResp.Body.Close()
	promStr := string(mBody)
	for _, needle := range []string{
		"labquorum_bounties_total 1",
		"labquorum_indexer_sync_runs_total 1",
		"labquorum_indexer_events_indexed_total 3",
	} {
		if !strings.Contains(promStr, needle) {
			t.Fatalf("expected metric %q in:\n%s", needle, promStr)
		}
	}

	// Verify pagination cursor headers when total > limit
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:             2,
		Sponsor:        "GSPONSOR",
		Title:          "TLA+ Paxos Spec",
		ArtifactHash:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Domain:         "CS_SYS",
		RewardAmount:   50_0000000,
		ReviewerPool:   10_0000000,
		RequiredQuorum: 2,
		Status:         "Open",
	})
	pResp, err := http.Get(ts.URL + "/api/v1/bounties/search?q=TLA&limit=1&offset=0")
	if err != nil || pResp.StatusCode != http.StatusOK {
		t.Fatalf("paginated search failed: %v", err)
	}
	if pResp.Header.Get("X-Total-Count") != "2" {
		t.Fatalf("expected X-Total-Count=2, got %q", pResp.Header.Get("X-Total-Count"))
	}
	if !strings.Contains(pResp.Header.Get("Link"), `rel="next"`) {
		t.Fatalf("expected Link rel=next header, got %q", pResp.Header.Get("Link"))
	}
	var pOut struct {
		Total      int  `json:"total"`
		NextOffset *int `json:"next_offset"`
	}
	_ = json.NewDecoder(pResp.Body).Decode(&pOut)
	pResp.Body.Close()
	if pOut.Total != 2 || pOut.NextOffset == nil || *pOut.NextOffset != 1 {
		t.Fatalf("expected next_offset=1, got %+v", pOut)
	}
}

func TestPOSTRateLimiter(t *testing.T) {
	st := store.NewMemoryStore()
	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv.SetPostRateLimit(2, time.Minute)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	for i := 0; i < 2; i++ {
		resp, err := http.Post(ts.URL+"/api/v1/verify-artifact", "application/json", bytes.NewBufferString(`{"content":"item"}`))
		if err != nil {
			t.Fatalf("POST #%d err: %v", i+1, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST #%d status=%d, want 200", i+1, resp.StatusCode)
		}
	}

	blocked, err := http.Post(ts.URL+"/api/v1/verify-artifact", "application/json", bytes.NewBufferString(`{"content":"item"}`))
	if err != nil {
		t.Fatalf("POST #3 err: %v", err)
	}
	blocked.Body.Close()
	if blocked.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("POST #3 status=%d, want 429", blocked.StatusCode)
	}
	if blocked.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429 response")
	}

	// GET requests remain unrestricted
	gResp, err := http.Get(ts.URL + "/health")
	if err != nil || gResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health after rate limit failed: %v", err)
	}
	gResp.Body.Close()

	// Verify OpenAPI 3.1 YAML and Atom XML certificate feed endpoints
	specResp, err := http.Get(ts.URL + "/openapi.yaml")
	if err != nil || specResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /openapi.yaml failed: %v", err)
	}
	specBody, _ := io.ReadAll(specResp.Body)
	specResp.Body.Close()
	if !strings.Contains(string(specBody), "openapi: 3.1.0") {
		t.Fatalf("unexpected openapi spec header: %s", string(specBody))
	}

	docsResp, err := http.Get(ts.URL + "/docs")
	if err != nil || docsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /docs failed: %v", err)
	}
	docsBody, _ := io.ReadAll(docsResp.Body)
	docsResp.Body.Close()
	if !strings.Contains(string(docsBody), `data-url="/openapi.yaml"`) {
		t.Fatalf("expected /docs to point at /openapi.yaml: %s", string(docsBody))
	}

	_ = st.UpsertCertificate(context.Background(), models.Certificate{
		CertID:       1,
		BountyID:     1,
		ArtifactHash: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Domain:       "CS_SYS",
		Replicator:   "GREP1",
		Outcome:      "Reproduced",
		QuorumVotes:  2,
		IssuedAt:     1796558503,
	})
	xmlResp, err := http.Get(ts.URL + "/api/v1/certificates/feed.xml")
	if err != nil || xmlResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/certificates/feed.xml failed: %v", err)
	}
	xmlBody, _ := io.ReadAll(xmlResp.Body)
	xmlResp.Body.Close()
	if !strings.Contains(string(xmlBody), "urn:labquorum:certificate:1") {
		t.Fatalf("unexpected feed.xml content: %s", string(xmlBody))
	}
	if !strings.Contains(string(xmlBody), `href="`+ts.URL+`/api/v1/certificates/1"`) {
		t.Fatalf("expected absolute certificate link in feed.xml: %s", string(xmlBody))
	}

	// Verify domain filtering on /api/v1/certificates
	_ = st.UpsertCertificate(context.Background(), models.Certificate{
		CertID:       2,
		BountyID:     2,
		ArtifactHash: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		Domain:       "BIOMED",
		Replicator:   "GREP2",
		Outcome:      "Reproduced",
		QuorumVotes:  2,
	})
	for _, tc := range []struct {
		url       string
		wantTotal int
	}{
		{ts.URL + "/api/v1/certificates?domain=BIOMED", 1},
		{ts.URL + "/api/v1/certificates?domain=ECON", 0},
	} {
		cResp, err := http.Get(tc.url)
		if err != nil || cResp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s failed: %v", tc.url, err)
		}
		var cOut struct {
			Total int `json:"total"`
		}
		_ = json.NewDecoder(cResp.Body).Decode(&cOut)
		cResp.Body.Close()
		if cOut.Total != tc.wantTotal {
			t.Fatalf("%s expected total %d, got %d", tc.url, tc.wantTotal, cOut.Total)
		}
	}
}

func TestCertificatesPaginationAndFilterBounds(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	targetHash := "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	for i := int64(1); i <= 4; i++ {
		h := targetHash
		dom := "CS_SYS"
		if i == 4 {
			h = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
			dom = "STEM"
		}
		_ = st.UpsertCertificate(ctx, models.Certificate{
			CertID:       i,
			BountyID:     i,
			ArtifactHash: h,
			Domain:       dom,
			Replicator:   "GREP",
			Outcome:      "Reproduced",
			QuorumVotes:  2,
		})
	}
	_ = st.UpsertReviewer(ctx, models.Reviewer{
		Address:           "GREVSTATS",
		Domain:            "CS_SYS",
		Active:            true,
		VerdictsSubmitted: 4,
		QuorumAgreements:  3,
	})
	_ = st.UpsertVote(ctx, models.VerdictVote{
		BountyID:  1,
		Reviewer:  "GREVSTATS",
		Verdict:   "Reproduced",
		NotesHash: "1111111111111111111111111111111111111111111111111111111111111111",
		CastAt:    1000,
	})

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Oversized limit clamps to 100 and negative offset clamps to 0
	resp, err := http.Get(ts.URL + "/api/v1/certificates?limit=250&offset=-4")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET certificates bounds failed: %v", err)
	}
	var cPage struct {
		Certificates []models.Certificate `json:"certificates"`
		Total        int                  `json:"total"`
		Limit        int                  `json:"limit"`
		Offset       int                  `json:"offset"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&cPage)
	resp.Body.Close()
	if cPage.Limit != 100 || cPage.Offset != 0 || cPage.Total != 4 || len(cPage.Certificates) != 4 {
		t.Fatalf("unexpected clamped bounds: %+v", cPage)
	}

	// Combined artifact_hash + domain filter
	combResp, err := http.Get(ts.URL + "/api/v1/certificates?artifact_hash=" + targetHash + "&domain=CS_SYS")
	if err != nil || combResp.StatusCode != http.StatusOK {
		t.Fatalf("GET combined cert filter failed: %v", err)
	}
	var combPage struct {
		Total int `json:"total"`
	}
	_ = json.NewDecoder(combResp.Body).Decode(&combPage)
	combResp.Body.Close()
	if combPage.Total != 3 {
		t.Fatalf("expected 3 matching certs, got %d", combPage.Total)
	}

	// Reviewer summary stats projection
	rsResp, err := http.Get(ts.URL + "/api/v1/reviewers/GREVSTATS/stats")
	if err != nil || rsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET reviewer stats failed: %v", err)
	}
	var rs models.ReviewerStats
	_ = json.NewDecoder(rsResp.Body).Decode(&rs)
	rsResp.Body.Close()
	if rs.AgreementRatePct != 75 || rs.VerdictsIndexed != 1 || len(rs.RecentVerdicts) != 1 {
		t.Fatalf("unexpected reviewer stats: %+v", rs)
	}
}

func TestBountiesCSVExportAndCommitmentsDetail(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:             1,
		Sponsor:        "GSPONSOR1",
		Title:          `Raft, "Replicated" Lab`,
		ArtifactHash:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Domain:         "CS_SYS",
		RewardAmount:   100_0000000,
		ReviewerPool:   20_0000000,
		RequiredQuorum: 2,
		Status:         "Submitted",
	})
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:             2,
		Sponsor:        "GSPONSOR2",
		Title:          "CRISPR Benchmark",
		ArtifactHash:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Domain:         "BIOMED",
		RewardAmount:   50_0000000,
		ReviewerPool:   10_0000000,
		RequiredQuorum: 2,
		Status:         "Open",
	})
	_ = st.UpsertCommitment(ctx, models.VerdictCommitment{
		BountyID:    1,
		Reviewer:    "GREV_COMMIT",
		Commitment:  "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		CommittedAt: 1700000000,
	})

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// BountyDetail exposes pending commitment counts and records
	dResp, err := http.Get(ts.URL + "/api/v1/bounties/1")
	if err != nil || dResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/bounties/1 failed: %v", err)
	}
	var detail models.BountyDetail
	_ = json.NewDecoder(dResp.Body).Decode(&detail)
	dResp.Body.Close()
	if detail.PendingCommitments != 1 || len(detail.Commitments) != 1 || detail.Commitments[0].Reviewer != "GREV_COMMIT" {
		t.Fatalf("expected 1 commitment on BountyDetail, got %+v", detail)
	}

	// CSV export supports domain filtering and RFC-4180 quoting
	csvResp, err := http.Get(ts.URL + "/api/v1/bounties/export.csv?domain=CS_SYS")
	if err != nil || csvResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/bounties/export.csv failed: %v", err)
	}
	defer csvResp.Body.Close()
	if ct := csvResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/csv") {
		t.Fatalf("expected text/csv content-type, got %q", ct)
	}
	records, err := csv.NewReader(csvResp.Body).ReadAll()
	if err != nil {
		t.Fatalf("parse CSV: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected header + 1 filtered row, got %d rows", len(records))
	}
	if records[0][0] != "id" || records[1][1] != `Raft, "Replicated" Lab` {
		t.Fatalf("unexpected CSV rows: %+v", records)
	}
}

func TestDomainsCertExportFiltersAndReviewerLeaderboard(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()

	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:             1,
		Sponsor:        "GSPONSOR1",
		Title:          "Open Systems Bounty",
		ArtifactHash:   "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Domain:         "CS_SYS",
		RewardAmount:   100_0000000,
		ReviewerPool:   20_0000000,
		RequiredQuorum: 2,
		Status:         "Open",
	})
	_ = st.UpsertBounty(ctx, models.Bounty{
		ID:             2,
		Sponsor:        "GSPONSOR2",
		Title:          "Finalized Bio Bounty",
		ArtifactHash:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Domain:         "BIOMED",
		RewardAmount:   200_0000000,
		ReviewerPool:   40_0000000,
		RequiredQuorum: 2,
		Status:         "Finalized",
	})

	_ = st.UpsertCertificate(ctx, models.Certificate{
		CertID:       1,
		BountyID:     2,
		ArtifactHash: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Domain:       "BIOMED",
		Replicator:   "GREP_BIO",
		Outcome:      "Reproduced",
		QuorumVotes:  2,
		IssuedAt:     1700000100,
		Disputed:     false,
	})
	_ = st.UpsertCertificate(ctx, models.Certificate{
		CertID:       2,
		BountyID:     3,
		ArtifactHash: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		Domain:       "CS_SYS",
		Replicator:   "GREP_CS",
		Outcome:      "FailedToReproduce",
		QuorumVotes:  2,
		IssuedAt:     1700000200,
		Disputed:     true,
	})

	_ = st.UpsertReviewer(ctx, models.Reviewer{
		Address:           "GREV_TOP",
		Domain:            "CS_SYS",
		Active:            true,
		VerdictsSubmitted: 10,
		QuorumAgreements:  9,
	})
	_ = st.UpsertReviewer(ctx, models.Reviewer{
		Address:           "GREV_MID",
		Domain:            "CS_SYS",
		Active:            true,
		VerdictsSubmitted: 4,
		QuorumAgreements:  3,
	})
	_ = st.UpsertReviewer(ctx, models.Reviewer{
		Address:           "GREV_INACTIVE",
		Domain:            "CS_SYS",
		Active:            false,
		VerdictsSubmitted: 20,
		QuorumAgreements:  20,
	})

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Domain summaries
	domResp, err := http.Get(ts.URL + "/api/v1/domains")
	if err != nil || domResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/domains failed: %v", err)
	}
	var domOut struct {
		Domains []models.DomainSummary `json:"domains"`
	}
	_ = json.NewDecoder(domResp.Body).Decode(&domOut)
	domResp.Body.Close()
	if len(domOut.Domains) != 2 || domOut.Domains[0].Domain != "BIOMED" || domOut.Domains[1].ActiveReviewers != 2 {
		t.Fatalf("unexpected domain summaries: %+v", domOut.Domains)
	}

	// 2. Certificate filters (outcome + disputed) and CSV export
	certResp, err := http.Get(ts.URL + "/api/v1/certificates?outcome=FailedToReproduce&disputed=true")
	if err != nil || certResp.StatusCode != http.StatusOK {
		t.Fatalf("GET filtered certificates failed: %v", err)
	}
	var certPage struct {
		Total        int                  `json:"total"`
		Certificates []models.Certificate `json:"certificates"`
	}
	_ = json.NewDecoder(certResp.Body).Decode(&certPage)
	certResp.Body.Close()
	if certPage.Total != 1 || certPage.Certificates[0].CertID != 2 {
		t.Fatalf("expected cert #2 only, got %+v", certPage)
	}

	csvResp, err := http.Get(ts.URL + "/api/v1/certificates/export.csv?domain=BIOMED&disputed=false")
	if err != nil || csvResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/certificates/export.csv failed: %v", err)
	}
	defer csvResp.Body.Close()
	rows, err := csv.NewReader(csvResp.Body).ReadAll()
	if err != nil || len(rows) != 2 || rows[1][0] != "1" || rows[1][6] != "GREP_BIO" {
		t.Fatalf("unexpected certificate CSV rows: err=%v rows=%+v", err, rows)
	}

	// 3. Reviewer leaderboard excludes inactive reviewers and orders by agreement count
	lbResp, err := http.Get(ts.URL + "/api/v1/reviewers/leaderboard?domain=CS_SYS")
	if err != nil || lbResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/reviewers/leaderboard failed: %v", err)
	}
	var lbOut struct {
		Total     int                               `json:"total"`
		Reviewers []models.ReviewerLeaderboardEntry `json:"reviewers"`
	}
	_ = json.NewDecoder(lbResp.Body).Decode(&lbOut)
	lbResp.Body.Close()
	if lbOut.Total != 2 || lbOut.Reviewers[0].Reviewer.Address != "GREV_TOP" || lbOut.Reviewers[0].AgreementRatePct != 90 {
		t.Fatalf("unexpected reviewer leaderboard: %+v", lbOut)
	}
}

func TestChallengeEndpoints(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	resolver := "GSTEWARD"
	_ = st.UpsertChallenge(ctx, models.CertificateChallenge{ChallengeID: 1, CertID: 5, Challenger: "GA", EvidenceURI: "ipfs://a", Status: "Rejected", Resolver: &resolver})
	_ = st.UpsertChallenge(ctx, models.CertificateChallenge{ChallengeID: 2, CertID: 5, Challenger: "GB", EvidenceURI: "ipfs://b", Status: "Open"})
	_ = st.UpsertChallenge(ctx, models.CertificateChallenge{ChallengeID: 3, CertID: 6, Challenger: "GA", EvidenceURI: "ipfs://c", Status: "Open"})

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	type page struct {
		Challenges []models.CertificateChallenge `json:"challenges"`
		Total      int                           `json:"total"`
	}
	get := func(path string, want int) page {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("GET %s: status %d, want %d", path, resp.StatusCode, want)
		}
		var p page
		_ = json.NewDecoder(resp.Body).Decode(&p)
		return p
	}

	if p := get("/api/v1/challenges", http.StatusOK); p.Total != 3 || p.Challenges[0].ChallengeID != 3 {
		t.Fatalf("expected 3 challenges newest first, got %+v", p)
	}
	if p := get("/api/v1/challenges?status=open", http.StatusOK); p.Total != 2 {
		t.Fatalf("expected 2 open challenges, got %d", p.Total)
	}
	if p := get("/api/v1/challenges?challenger=GA&cert_id=5", http.StatusOK); p.Total != 1 {
		t.Fatalf("expected 1 challenge by GA on cert 5, got %d", p.Total)
	}
	if p := get("/api/v1/challenges?cert_id=5", http.StatusOK); p.Total != 2 {
		t.Fatalf("expected 2 challenges on cert 5, got %d", p.Total)
	}
	get("/api/v1/challenges?status=bogus", http.StatusBadRequest)
	get("/api/v1/challenges?cert_id=abc", http.StatusBadRequest)
	get("/api/v1/challenges/99", http.StatusNotFound)

	resp, err := http.Get(ts.URL + "/api/v1/challenges/1")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET challenge 1 failed: %v", err)
	}
	var c models.CertificateChallenge
	_ = json.NewDecoder(resp.Body).Decode(&c)
	resp.Body.Close()
	if c.Status != "Rejected" || c.Resolver == nil || *c.Resolver != "GSTEWARD" {
		t.Fatalf("unexpected challenge: %+v", c)
	}

	sResp, err := http.Get(ts.URL + "/api/v1/stats")
	if err != nil {
		t.Fatalf("GET stats: %v", err)
	}
	var stats models.ProtocolStats
	_ = json.NewDecoder(sResp.Body).Decode(&stats)
	sResp.Body.Close()
	if stats.TotalChallenges != 3 || stats.OpenChallenges != 2 || stats.RejectedChallenges != 1 || stats.UpheldChallenges != 0 {
		t.Fatalf("unexpected challenge stats: %+v", stats)
	}

	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET metrics: %v", err)
	}
	body, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if !strings.Contains(string(body), "labquorum_challenges_open 2\n") {
		t.Fatalf("metrics missing open challenge gauge:\n%s", body)
	}
}

func TestReplicatorProfileAndLeaderboard(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	certs := []models.Certificate{
		{CertID: 1, BountyID: 1, Replicator: "GALICE", Domain: "CS_SYS", Outcome: "Reproduced", IssuedAt: 100},
		{CertID: 2, BountyID: 2, Replicator: "GALICE", Domain: "BIOMED", Outcome: "FailedToReproduce", IssuedAt: 300, Disputed: true},
		{CertID: 3, BountyID: 3, Replicator: "GBOB", Domain: "CS_SYS", Outcome: "Reproduced", IssuedAt: 200},
		{CertID: 4, BountyID: 4, Replicator: "GBOB", Domain: "CS_SYS", Outcome: "Reproduced", IssuedAt: 250},
	}
	for _, c := range certs {
		_ = st.UpsertCertificate(ctx, c)
	}
	for id, reward := range map[int64]int64{1: 500, 2: 700, 3: 100, 4: 100} {
		_ = st.UpsertBounty(ctx, models.Bounty{ID: id, Status: "Finalized", RewardAmount: reward})
	}

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/replicators/GALICE")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET replicator failed: %v %v", err, resp)
	}
	var p models.ReplicatorProfile
	_ = json.NewDecoder(resp.Body).Decode(&p)
	resp.Body.Close()
	if p.CertificatesTotal != 2 || p.Reproduced != 1 || p.FailedToReproduce != 1 || p.Disputed != 1 ||
		p.TotalEarned != 1200 || p.FirstCertifiedAt != 100 || p.LastCertifiedAt != 300 ||
		len(p.Domains) != 2 || p.Domains[0] != "BIOMED" || len(p.Certificates) != 2 || p.Certificates[0].CertID != 2 {
		t.Fatalf("unexpected profile: %+v", p)
	}

	missing, _ := http.Get(ts.URL + "/api/v1/replicators/GNOBODY")
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown replicator, got %d", missing.StatusCode)
	}
	missing.Body.Close()

	lbResp, err := http.Get(ts.URL + "/api/v1/replicators/leaderboard")
	if err != nil || lbResp.StatusCode != http.StatusOK {
		t.Fatalf("GET leaderboard failed: %v", err)
	}
	var lb struct {
		Replicators []models.ReplicatorProfile `json:"replicators"`
		Total       int                        `json:"total"`
	}
	_ = json.NewDecoder(lbResp.Body).Decode(&lb)
	lbResp.Body.Close()
	// Bob has 2 undisputed certs vs Alice's 1, so Bob ranks first despite lower earnings.
	if lb.Total != 2 || lb.Replicators[0].Address != "GBOB" || len(lb.Replicators[0].Certificates) != 0 {
		t.Fatalf("unexpected leaderboard: %+v", lb)
	}

	domResp, _ := http.Get(ts.URL + "/api/v1/replicators/leaderboard?domain=BIOMED")
	_ = json.NewDecoder(domResp.Body).Decode(&lb)
	domResp.Body.Close()
	if lb.Total != 1 || lb.Replicators[0].Address != "GALICE" || lb.Replicators[0].TotalEarned != 700 {
		t.Fatalf("unexpected domain leaderboard: %+v", lb)
	}
}

func TestActivityEndpoint(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	b1, b2, c1 := int64(1), int64(2), int64(9)
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "a", Ledger: 10, Kind: "bounty_created", BountyID: &b1, Actor: "GSPON"})
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "b", Ledger: 11, Kind: "bounty_created", BountyID: &b2, Actor: "GSPON"})
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "c", Ledger: 12, Kind: "certificate_minted", BountyID: &b1, CertID: &c1, Actor: "GREP"})

	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	type page struct {
		Events []models.ActivityEvent `json:"events"`
		Total  int                    `json:"total"`
		Limit  int                    `json:"limit"`
	}
	get := func(path string, want int) page {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("GET %s: status %d, want %d", path, resp.StatusCode, want)
		}
		var p page
		_ = json.NewDecoder(resp.Body).Decode(&p)
		return p
	}

	if p := get("/api/v1/activity", http.StatusOK); p.Total != 3 || p.Events[0].ID != "c" || p.Limit != 20 {
		t.Fatalf("expected newest-first feed of 3, got %+v", p)
	}
	if p := get("/api/v1/activity?bounty_id=1", http.StatusOK); p.Total != 2 {
		t.Fatalf("expected 2 events for bounty 1, got %d", p.Total)
	}
	if p := get("/api/v1/activity?cert_id=9", http.StatusOK); p.Total != 1 || p.Events[0].Kind != "certificate_minted" {
		t.Fatalf("unexpected cert filter result %+v", p)
	}
	if p := get("/api/v1/activity?actor=GSPON&kind=bounty_created&limit=1&offset=1", http.StatusOK); p.Total != 2 || len(p.Events) != 1 || p.Events[0].ID != "a" {
		t.Fatalf("unexpected paged actor feed %+v", p)
	}
	get("/api/v1/activity?bounty_id=x", http.StatusBadRequest)
	get("/api/v1/activity?cert_id=-1", http.StatusBadRequest)
}

func TestActivityAtomFeed(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()
	b1, c1, ch1 := int64(1), int64(4), int64(2)
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "e1", Ledger: 10, At: 1_796_500_000, Kind: "bounty_created", BountyID: &b1, Actor: "GSPONSOR1234567890", Domain: "CS_SYS", Amount: 100_0000000})
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "e2", Ledger: 11, At: 1_796_600_000, Kind: "challenge_resolved", CertID: &c1, ChallengeID: &ch1, Actor: "GSTEWARD", Detail: "Upheld"})

	type entry struct {
		Title   string `xml:"title"`
		ID      string `xml:"id"`
		Updated string `xml:"updated"`
		Link    struct {
			Href string `xml:"href,attr"`
		} `xml:"link"`
	}
	type feed struct {
		Title   string  `xml:"title"`
		Updated string  `xml:"updated"`
		Entries []entry `xml:"entry"`
	}
	fetch := func(t *testing.T, base, path string) feed {
		t.Helper()
		resp, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/atom+xml") {
			t.Fatalf("GET %s: status %d, type %q", path, resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		var f feed
		if err := xml.NewDecoder(resp.Body).Decode(&f); err != nil {
			t.Fatalf("decode feed: %v", err)
		}
		return f
	}

	// Without PUBLIC_APP_URL, links point at the indexer API on the request host.
	srv := NewServer(config.Config{AllowedOrigins: "*"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	f := fetch(t, ts.URL, "/api/v1/activity/feed.xml")
	if f.Title != "LabQuorum protocol activity" || len(f.Entries) != 2 || f.Updated != "2026-12-06T23:33:20Z" {
		t.Fatalf("unexpected feed: %+v", f)
	}
	if e := f.Entries[0]; e.Title != "Challenge #2 on certificate #4 was upheld" || e.Link.Href != ts.URL+"/api/v1/challenges/2" || e.ID != "urn:labquorum:event:e2" {
		t.Fatalf("unexpected newest entry: %+v", e)
	}
	if e := f.Entries[1]; e.Title != "GSPONS…7890 posted bounty #1 with a 100.00 USDC reward" {
		t.Fatalf("unexpected bounty entry title: %q", e.Title)
	}

	// With PUBLIC_APP_URL, links point at web app pages; filters narrow the feed and title.
	appSrv := NewServer(config.Config{AllowedOrigins: "*", PublicAppURL: "https://app.example.org"}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	appTS := httptest.NewServer(appSrv.Handler())
	defer appTS.Close()
	f = fetch(t, appTS.URL, "/api/v1/activity/feed.xml?bounty_id=1")
	if f.Title != "LabQuorum activity: bounty #1" || len(f.Entries) != 1 || f.Entries[0].Link.Href != "https://app.example.org/bounties/1" {
		t.Fatalf("unexpected filtered feed: %+v", f)
	}
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "e3", Ledger: 12, At: 1_796_700_000, Kind: "reviewer_registered", Actor: "GREVIEWER", Domain: "BIOMED"})
	f = fetch(t, appTS.URL, "/api/v1/activity/feed.xml?actor=GREVIEWER")
	if len(f.Entries) != 1 || f.Entries[0].Link.Href != "https://app.example.org/reviewers/GREVIEWER" || f.Entries[0].Title != "GREVIEWER joined the BIOMED reviewer pool" {
		t.Fatalf("unexpected reviewer feed: %+v", f)
	}
	b9, c9 := int64(9), int64(9)
	_ = st.RecordActivity(ctx, models.ActivityEvent{ID: "e4", Ledger: 13, At: 1_796_800_000, Kind: "certificate_minted", BountyID: &b9, CertID: &c9, Actor: "GREP", Domain: "BIOMED", Detail: "Reproduced"})
	f = fetch(t, appTS.URL, "/api/v1/activity/feed.xml?cert_id=9")
	if len(f.Entries) != 1 || f.Entries[0].Link.Href != "https://app.example.org/certificates/9" {
		t.Fatalf("certificate events should link to the certificate page: %+v", f)
	}
	if resp, err := http.Get(appTS.URL + "/api/v1/activity/feed.xml?cert_id=nope"); err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad cert_id, got %v %v", resp, err)
	}
}
