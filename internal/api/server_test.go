package api

import (
	"bytes"
	"context"
	"encoding/json"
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
