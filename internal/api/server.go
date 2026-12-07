package api

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Labquorum/labquorum-indexer/docs"
	"github.com/Labquorum/labquorum-indexer/internal/config"
	"github.com/Labquorum/labquorum-indexer/internal/indexer"
	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

type MetricsProvider interface {
	Snapshot() indexer.MetricsSnapshot
}

type Server struct {
	cfg     config.Config
	store   store.Store
	logger  *slog.Logger
	mux     *http.ServeMux
	metrics MetricsProvider
	limiter *postRateLimiter
}

func NewServer(cfg config.Config, st store.Store, logger *slog.Logger) *Server {
	rateLimit := cfg.PostRateLimitPerMin
	if rateLimit <= 0 {
		rateLimit = 30
	}
	s := &Server{
		cfg:     cfg,
		store:   st,
		logger:  logger,
		mux:     http.NewServeMux(),
		limiter: newPostRateLimiter(rateLimit, time.Minute),
	}
	s.routes()
	return s
}

func (s *Server) SetMetrics(m MetricsProvider) {
	s.metrics = m
}

func (s *Server) SetPostRateLimit(limit int, window time.Duration) {
	s.limiter = newPostRateLimiter(limit, window)
}

func (s *Server) Handler() http.Handler {
	return s.withCORS(s.withRateLimit(s.mux))
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("GET /openapi.yaml", s.handleOpenAPISpec)
	s.mux.HandleFunc("GET /docs", s.handleAPIDocs)
	s.mux.HandleFunc("GET /api/v1/stats", s.handleStats)
	s.mux.HandleFunc("GET /api/v1/activity", s.handleListActivity)
	s.mux.HandleFunc("GET /api/v1/activity/feed.xml", s.handleActivityFeedXML)
	s.mux.HandleFunc("GET /api/v1/domains", s.handleListDomains)
	s.mux.HandleFunc("GET /api/v1/bounties", s.handleListBounties)
	s.mux.HandleFunc("GET /api/v1/bounties/search", s.handleSearchBounties)
	s.mux.HandleFunc("GET /api/v1/bounties/export.csv", s.handleExportBountiesCSV)
	s.mux.HandleFunc("GET /api/v1/bounties/{id}", s.handleGetBounty)
	s.mux.HandleFunc("POST /api/v1/bounties/metadata", s.handleUpsertMetadata)
	s.mux.HandleFunc("GET /api/v1/certificates", s.handleListCertificates)
	s.mux.HandleFunc("GET /api/v1/certificates/export.csv", s.handleExportCertificatesCSV)
	s.mux.HandleFunc("GET /api/v1/certificates/feed.json", s.handleCertificatesFeed)
	s.mux.HandleFunc("GET /api/v1/certificates/feed.xml", s.handleCertificatesFeedXML)
	s.mux.HandleFunc("GET /api/v1/certificates/{id}", s.handleGetCertificate)
	s.mux.HandleFunc("GET /api/v1/certificates/by-artifact/{hash}", s.handleCertsByArtifact)
	s.mux.HandleFunc("GET /api/v1/replicators/leaderboard", s.handleReplicatorLeaderboard)
	s.mux.HandleFunc("GET /api/v1/replicators/{address}", s.handleGetReplicator)
	s.mux.HandleFunc("GET /api/v1/challenges", s.handleListChallenges)
	s.mux.HandleFunc("GET /api/v1/challenges/{id}", s.handleGetChallenge)
	s.mux.HandleFunc("GET /api/v1/reviewers", s.handleListReviewers)
	s.mux.HandleFunc("GET /api/v1/reviewers/leaderboard", s.handleReviewerLeaderboard)
	s.mux.HandleFunc("GET /api/v1/reviewers/{address}", s.handleGetReviewer)
	s.mux.HandleFunc("GET /api/v1/reviewers/{address}/stats", s.handleGetReviewerStats)
	s.mux.HandleFunc("GET /api/v1/stewards", s.handleListStewards)
	s.mux.HandleFunc("POST /api/v1/verify-artifact", s.handleVerifyArtifact)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	lastLedger, _ := s.store.GetLastLedger(r.Context())
	s.writeJSON(w, http.StatusOK, map[string]any{
		"status":      "ok",
		"service":     "labquorum-indexer",
		"last_ledger": lastLedger,
		"contracts": map[string]string{
			"reviewer_registry":    s.cfg.ReviewerRegistryContract,
			"replication_registry": s.cfg.ReplicationRegistryContract,
			"bounty_escrow":        s.cfg.BountyEscrowContract,
			"test_faucet":          s.cfg.TestFaucetContract,
		},
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.GetStats(r.Context())
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load stats")
		return
	}
	s.writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleListDomains(w http.ResponseWriter, r *http.Request) {
	domains, err := s.store.ListDomainSummaries(r.Context())
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load domain summaries")
		return
	}
	if domains == nil {
		domains = []models.DomainSummary{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"domains": domains})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.GetStats(r.Context())
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load stats for metrics")
		return
	}
	var snap indexer.MetricsSnapshot
	if s.metrics != nil {
		snap = s.metrics.Snapshot()
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w,
		"# TYPE labquorum_bounties_total gauge\n"+
			"labquorum_bounties_total %d\n"+
			"# TYPE labquorum_bounties_open gauge\n"+
			"labquorum_bounties_open %d\n"+
			"# TYPE labquorum_bounties_finalized gauge\n"+
			"labquorum_bounties_finalized %d\n"+
			"# TYPE labquorum_certificates_total gauge\n"+
			"labquorum_certificates_total %d\n"+
			"# TYPE labquorum_reviewers_active gauge\n"+
			"labquorum_reviewers_active %d\n"+
			"# TYPE labquorum_escrowed_stroops gauge\n"+
			"labquorum_escrowed_stroops %d\n"+
			"# TYPE labquorum_paid_out_stroops gauge\n"+
			"labquorum_paid_out_stroops %d\n"+
			"# TYPE labquorum_last_ledger gauge\n"+
			"labquorum_last_ledger %d\n"+
			"# TYPE labquorum_certificates_disputed gauge\n"+
			"labquorum_certificates_disputed %d\n"+
			"# TYPE labquorum_challenges_total gauge\n"+
			"labquorum_challenges_total %d\n"+
			"# TYPE labquorum_challenges_open gauge\n"+
			"labquorum_challenges_open %d\n"+
			"# TYPE labquorum_challenges_upheld gauge\n"+
			"labquorum_challenges_upheld %d\n"+
			"# TYPE labquorum_challenges_rejected gauge\n"+
			"labquorum_challenges_rejected %d\n"+
			"# TYPE labquorum_indexer_sync_runs_total counter\n"+
			"labquorum_indexer_sync_runs_total %d\n"+
			"# TYPE labquorum_indexer_sync_errors_total counter\n"+
			"labquorum_indexer_sync_errors_total %d\n"+
			"# TYPE labquorum_indexer_events_indexed_total counter\n"+
			"labquorum_indexer_events_indexed_total %d\n"+
			"# TYPE labquorum_indexer_last_sync_timestamp_seconds gauge\n"+
			"labquorum_indexer_last_sync_timestamp_seconds %d\n",
		stats.TotalBounties,
		stats.OpenBounties,
		stats.FinalizedBounties,
		stats.TotalCertificates,
		stats.ActiveReviewers,
		stats.TotalEscrowed,
		stats.TotalPaidOut,
		stats.LastLedger,
		stats.DisputedCertificates,
		stats.TotalChallenges,
		stats.OpenChallenges,
		stats.UpheldChallenges,
		stats.RejectedChallenges,
		snap.SyncRuns,
		snap.SyncErrors,
		snap.EventsIndexed,
		snap.LastSyncUnix,
	)
}

func parsePagination(r *http.Request) (offset int, limit int) {
	limit = 20
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > 100 {
				limit = 100
			} else {
				limit = n
			}
		}
	}
	if raw := r.URL.Query().Get("offset"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}
	return offset, limit
}

func paginateSlice[T any](items []T, offset, limit int) ([]T, int) {
	total := len(items)
	if offset >= total {
		return []T{}, total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return items[offset:end], total
}

func (s *Server) writePaginatedBounties(w http.ResponseWriter, r *http.Request, bounties []models.Bounty, query string) {
	if bounties == nil {
		bounties = []models.Bounty{}
	}
	offset, limit := parsePagination(r)
	page, total := paginateSlice(bounties, offset, limit)
	w.Header().Set("X-Total-Count", strconv.Itoa(total))
	payload := map[string]any{
		"bounties": page,
		"total":    total,
		"limit":    limit,
		"offset":   offset,
	}
	if offset+len(page) < total {
		nextOffset := offset + limit
		payload["next_offset"] = nextOffset
		q := r.URL.Query()
		q.Set("offset", strconv.Itoa(nextOffset))
		q.Set("limit", strconv.Itoa(limit))
		w.Header().Set("Link", fmt.Sprintf(`<%s?%s>; rel="next"`, r.URL.Path, q.Encode()))
	}
	if query != "" {
		payload["query"] = query
	}
	s.writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleListBounties(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	bounties, err := s.store.ListBounties(r.Context(), store.BountyFilter{
		Status:   q.Get("status"),
		Domain:   q.Get("domain"),
		Sponsor:  q.Get("sponsor"),
		Claimant: q.Get("claimant"),
	})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to list bounties")
		return
	}
	s.writePaginatedBounties(w, r, bounties, "")
}

func (s *Server) handleSearchBounties(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	term := strings.TrimSpace(q.Get("q"))
	bounties, err := s.store.SearchBounties(r.Context(), term, store.BountyFilter{
		Status:   q.Get("status"),
		Domain:   q.Get("domain"),
		Sponsor:  q.Get("sponsor"),
		Claimant: q.Get("claimant"),
	})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to search bounties")
		return
	}
	s.writePaginatedBounties(w, r, bounties, term)
}

func (s *Server) handleExportBountiesCSV(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.BountyFilter{
		Status:   q.Get("status"),
		Domain:   q.Get("domain"),
		Sponsor:  q.Get("sponsor"),
		Claimant: q.Get("claimant"),
	}
	term := strings.TrimSpace(q.Get("q"))

	var (
		bounties []models.Bounty
		err      error
	)
	if term != "" {
		bounties, err = s.store.SearchBounties(r.Context(), term, filter)
	} else {
		bounties, err = s.store.ListBounties(r.Context(), filter)
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to export bounties")
		return
	}

	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="labquorum-bounties.csv"`)
	w.WriteHeader(http.StatusOK)

	cw := csv.NewWriter(w)
	_ = cw.Write([]string{
		"id", "title", "domain", "status", "sponsor", "claimant",
		"reward_stroops", "reviewer_pool_stroops", "claim_bond_held_stroops",
		"required_quorum", "reproduced_votes", "failed_votes", "inconclusive_votes",
		"final_outcome", "certificate_id", "artifact_hash", "report_uri",
		"claim_deadline", "created_at",
	})
	for _, b := range bounties {
		claimant := ""
		if b.Claimant != nil {
			claimant = *b.Claimant
		}
		finalOutcome := ""
		if b.FinalOutcome != nil {
			finalOutcome = *b.FinalOutcome
		}
		certID := ""
		if b.CertificateID != nil {
			certID = strconv.FormatInt(*b.CertificateID, 10)
		}
		reportURI := ""
		if b.ReportURI != nil {
			reportURI = *b.ReportURI
		}
		_ = cw.Write([]string{
			strconv.FormatInt(b.ID, 10),
			b.Title,
			b.Domain,
			b.Status,
			b.Sponsor,
			claimant,
			strconv.FormatInt(b.RewardAmount, 10),
			strconv.FormatInt(b.ReviewerPool, 10),
			strconv.FormatInt(b.ClaimBondHeld, 10),
			strconv.FormatInt(int64(b.RequiredQuorum), 10),
			strconv.FormatInt(int64(b.ReproducedVotes), 10),
			strconv.FormatInt(int64(b.FailedVotes), 10),
			strconv.FormatInt(int64(b.InconclusiveVotes), 10),
			finalOutcome,
			certID,
			b.ArtifactHash,
			reportURI,
			strconv.FormatInt(b.ClaimDeadline, 10),
			strconv.FormatInt(b.CreatedAt, 10),
		})
	}
	cw.Flush()
}

func (s *Server) handleGetBounty(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		s.writeError(w, http.StatusBadRequest, "invalid bounty id")
		return
	}
	bounty, err := s.store.GetBounty(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		s.writeError(w, http.StatusNotFound, "bounty not found")
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load bounty")
		return
	}

	votes, err := s.store.GetVotes(r.Context(), id)
	if err != nil || votes == nil {
		votes = []models.VerdictVote{}
	}

	commitments, err := s.store.GetCommitments(r.Context(), id)
	if err != nil || commitments == nil {
		commitments = []models.VerdictCommitment{}
	}

	var cert *models.Certificate
	if bounty.CertificateID != nil {
		if c, err := s.store.GetCertificate(r.Context(), *bounty.CertificateID); err == nil {
			cert = c
		}
	}

	meta, _ := s.store.GetMetadata(r.Context(), bounty.ArtifactHash)

	s.writeJSON(w, http.StatusOK, models.BountyDetail{
		Bounty:             *bounty,
		Votes:              votes,
		Commitments:        commitments,
		PendingCommitments: len(commitments),
		Certificate:        cert,
		Metadata:           meta,
	})
}

type metadataRequest struct {
	ArtifactHash      string `json:"artifact_hash"`
	DOI               string `json:"doi"`
	RepoURL           string `json:"repo_url"`
	Summary           string `json:"summary"`
	ReproductionSteps string `json:"reproduction_steps"`
}

func (s *Server) handleUpsertMetadata(w http.ResponseWriter, r *http.Request) {
	var req metadataRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid json payload")
		return
	}
	hash := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(req.ArtifactHash)), "0x")
	if len(hash) != 64 {
		s.writeError(w, http.StatusBadRequest, "artifact_hash must be 64 hex characters")
		return
	}
	if _, err := hex.DecodeString(hash); err != nil {
		s.writeError(w, http.StatusBadRequest, "artifact_hash must be valid hex")
		return
	}
	meta := models.BountyMetadata{
		ArtifactHash:      hash,
		DOI:               strings.TrimSpace(req.DOI),
		RepoURL:           strings.TrimSpace(req.RepoURL),
		Summary:           strings.TrimSpace(req.Summary),
		ReproductionSteps: strings.TrimSpace(req.ReproductionSteps),
		CreatedAt:         time.Now().UTC(),
	}
	if err := s.store.UpsertMetadata(r.Context(), meta); err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to save metadata")
		return
	}
	s.writeJSON(w, http.StatusCreated, meta)
}

func parseCertificateFilter(r *http.Request) store.CertificateFilter {
	q := r.URL.Query()
	var disputed *bool
	if raw := strings.TrimSpace(q.Get("disputed")); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			disputed = &b
		}
	}
	return store.CertificateFilter{
		ArtifactHash: strings.TrimPrefix(strings.ToLower(q.Get("artifact_hash")), "0x"),
		Domain:       q.Get("domain"),
		Outcome:      q.Get("outcome"),
		Replicator:   q.Get("replicator"),
		Disputed:     disputed,
	}
}

func (s *Server) handleListCertificates(w http.ResponseWriter, r *http.Request) {
	certs, err := s.store.ListCertificates(r.Context(), parseCertificateFilter(r))
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to list certificates")
		return
	}
	if certs == nil {
		certs = []models.Certificate{}
	}
	offset, limit := parsePagination(r)
	page, total := paginateSlice(certs, offset, limit)
	s.writeJSON(w, http.StatusOK, map[string]any{
		"certificates": page,
		"total":        total,
		"limit":        limit,
		"offset":       offset,
	})
}

func (s *Server) handleExportCertificatesCSV(w http.ResponseWriter, r *http.Request) {
	certs, err := s.store.ListCertificates(r.Context(), parseCertificateFilter(r))
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to export certificates")
		return
	}

	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="labquorum-certificates.csv"`)
	w.WriteHeader(http.StatusOK)

	cw := csv.NewWriter(w)
	_ = cw.Write([]string{
		"cert_id", "bounty_id", "domain", "outcome", "disputed", "quorum_votes",
		"replicator", "artifact_hash", "report_hash", "target_uri", "report_uri", "issued_at",
	})
	for _, c := range certs {
		_ = cw.Write([]string{
			strconv.FormatInt(c.CertID, 10),
			strconv.FormatInt(c.BountyID, 10),
			c.Domain,
			c.Outcome,
			strconv.FormatBool(c.Disputed),
			strconv.FormatInt(int64(c.QuorumVotes), 10),
			c.Replicator,
			c.ArtifactHash,
			c.ReportHash,
			c.TargetURI,
			c.ReportURI,
			strconv.FormatInt(c.IssuedAt, 10),
		})
	}
	cw.Flush()
}

func (s *Server) handleCertificatesFeed(w http.ResponseWriter, r *http.Request) {
	certs, err := s.store.ListCertificates(r.Context(), store.CertificateFilter{})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load certificate feed")
		return
	}
	page, _ := paginateSlice(certs, 0, 50)
	s.writeJSON(w, http.StatusOK, map[string]any{
		"version": "https://jsonfeed.org/version/1.1",
		"title":   "LabQuorum Replication Certificates",
		"items":   page,
	})
}

type atomFeed struct {
	XMLName xml.Name    `xml:"feed"`
	Xmlns   string      `xml:"xmlns,attr"`
	Title   string      `xml:"title"`
	ID      string      `xml:"id"`
	Updated string      `xml:"updated"`
	Entries []atomEntry `xml:"entry"`
}

type atomEntry struct {
	Title   string   `xml:"title"`
	ID      string   `xml:"id"`
	Updated string   `xml:"updated"`
	Link    atomLink `xml:"link"`
	Summary string   `xml:"summary"`
}

type atomLink struct {
	Href string `xml:"href,attr"`
}

func (s *Server) handleCertificatesFeedXML(w http.ResponseWriter, r *http.Request) {
	certs, err := s.store.ListCertificates(r.Context(), store.CertificateFilter{})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load certificate feed")
		return
	}
	page, _ := paginateSlice(certs, 0, 50)
	feedUpdated := time.Now().UTC().Format(time.RFC3339)
	entries := make([]atomEntry, 0, len(page))
	for i, c := range page {
		ts := time.Unix(c.IssuedAt, 0).UTC().Format(time.RFC3339)
		if c.IssuedAt <= 0 {
			ts = feedUpdated
		}
		if i == 0 {
			feedUpdated = ts
		}
		entries = append(entries, atomEntry{
			Title:   fmt.Sprintf("Certificate #%d — %s (%s)", c.CertID, c.Domain, c.Outcome),
			ID:      fmt.Sprintf("urn:labquorum:certificate:%d", c.CertID),
			Updated: ts,
			Link: atomLink{Href: s.feedLink(r,
				"/verify?hash="+url.QueryEscape(c.ArtifactHash),
				fmt.Sprintf("/api/v1/certificates/%d", c.CertID))},
			Summary: fmt.Sprintf("Artifact %s replicated by %s (%d votes); Report URI: %s", c.ArtifactHash, c.Replicator, c.QuorumVotes, c.ReportURI),
		})
	}
	feed := atomFeed{
		Xmlns:   "http://www.w3.org/2005/Atom",
		Title:   "LabQuorum Replication Certificates",
		ID:      "urn:labquorum:certificates",
		Updated: feedUpdated,
		Entries: entries,
	}
	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(feed)
}

func (s *Server) handleOpenAPISpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(docs.OpenAPISpecYAML)
}

func (s *Server) handleAPIDocs(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(docs.APIDocsHTML)
}

func (s *Server) handleGetCertificate(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		s.writeError(w, http.StatusBadRequest, "invalid certificate id")
		return
	}
	cert, err := s.store.GetCertificate(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		s.writeError(w, http.StatusNotFound, "certificate not found")
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load certificate")
		return
	}
	s.writeJSON(w, http.StatusOK, cert)
}

func (s *Server) handleCertsByArtifact(w http.ResponseWriter, r *http.Request) {
	hash := strings.TrimPrefix(strings.ToLower(r.PathValue("hash")), "0x")
	certs, err := s.store.ListCertificates(r.Context(), store.CertificateFilter{ArtifactHash: hash})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to query certificates")
		return
	}
	if certs == nil {
		certs = []models.Certificate{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"artifact_hash": hash,
		"certificates":  certs,
	})
}

func (s *Server) handleListReviewers(w http.ResponseWriter, r *http.Request) {
	domain := r.URL.Query().Get("domain")
	activeOnly := r.URL.Query().Get("active") == "true"
	reviewers, err := s.store.ListReviewers(r.Context(), domain, activeOnly)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to list reviewers")
		return
	}
	if reviewers == nil {
		reviewers = []models.Reviewer{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"reviewers": reviewers})
}

func (s *Server) loadReviewer(w http.ResponseWriter, r *http.Request) (*models.Reviewer, bool) {
	addr := r.PathValue("address")
	rev, err := s.store.GetReviewer(r.Context(), addr)
	if errors.Is(err, store.ErrNotFound) {
		s.writeError(w, http.StatusNotFound, "reviewer not found")
		return nil, false
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load reviewer")
		return nil, false
	}
	return rev, true
}

func (s *Server) handleGetReviewer(w http.ResponseWriter, r *http.Request) {
	rev, ok := s.loadReviewer(w, r)
	if !ok {
		return
	}
	s.writeJSON(w, http.StatusOK, rev)
}

func reviewerAgreementRate(r models.Reviewer) float64 {
	if r.VerdictsSubmitted <= 0 {
		return 0
	}
	return float64(r.QuorumAgreements) * 100 / float64(r.VerdictsSubmitted)
}

func (s *Server) handleReviewerLeaderboard(w http.ResponseWriter, r *http.Request) {
	domain := r.URL.Query().Get("domain")
	reviewers, err := s.store.ListReviewers(r.Context(), domain, true)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load reviewer leaderboard")
		return
	}
	entries := make([]models.ReviewerLeaderboardEntry, 0, len(reviewers))
	for _, rev := range reviewers {
		entries = append(entries, models.ReviewerLeaderboardEntry{
			Reviewer:         rev,
			AgreementRatePct: reviewerAgreementRate(rev),
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Reviewer.QuorumAgreements != entries[j].Reviewer.QuorumAgreements {
			return entries[i].Reviewer.QuorumAgreements > entries[j].Reviewer.QuorumAgreements
		}
		if entries[i].AgreementRatePct != entries[j].AgreementRatePct {
			return entries[i].AgreementRatePct > entries[j].AgreementRatePct
		}
		if entries[i].Reviewer.VerdictsSubmitted != entries[j].Reviewer.VerdictsSubmitted {
			return entries[i].Reviewer.VerdictsSubmitted > entries[j].Reviewer.VerdictsSubmitted
		}
		return entries[i].Reviewer.Address < entries[j].Reviewer.Address
	})
	offset, limit := parsePagination(r)
	page, total := paginateSlice(entries, offset, limit)
	s.writeJSON(w, http.StatusOK, map[string]any{
		"reviewers": page,
		"total":     total,
		"limit":     limit,
		"offset":    offset,
	})
}

func (s *Server) handleGetReviewerStats(w http.ResponseWriter, r *http.Request) {
	rev, ok := s.loadReviewer(w, r)
	if !ok {
		return
	}
	votes, err := s.store.ListVotesByReviewer(r.Context(), rev.Address)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load reviewer votes")
		return
	}
	if votes == nil {
		votes = []models.VerdictVote{}
	}
	s.writeJSON(w, http.StatusOK, models.ReviewerStats{
		Reviewer:         *rev,
		AgreementRatePct: reviewerAgreementRate(*rev),
		VerdictsIndexed:  len(votes),
		RecentVerdicts:   votes,
	})
}

func (s *Server) handleListStewards(w http.ResponseWriter, r *http.Request) {
	stewards, err := s.store.ListDomainStewards(r.Context())
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to list domain stewards")
		return
	}
	if stewards == nil {
		stewards = []models.DomainSteward{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"stewards": stewards})
}

type verifyArtifactRequest struct {
	Content string `json:"content"`
}

func (s *Server) handleVerifyArtifact(w http.ResponseWriter, r *http.Request) {
	var req verifyArtifactRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid json payload")
		return
	}
	if strings.TrimSpace(req.Content) == "" {
		s.writeError(w, http.StatusBadRequest, "content is required")
		return
	}
	sum := sha256.Sum256([]byte(req.Content))
	digest := hex.EncodeToString(sum[:])
	certs, _ := s.store.ListCertificates(r.Context(), store.CertificateFilter{ArtifactHash: digest})
	if certs == nil {
		certs = []models.Certificate{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"sha256":         digest,
		"matching_certs": len(certs),
		"certificates":   certs,
	})
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		s.logger.Error("encode response", "error", err)
	}
}

func (s *Server) writeError(w http.ResponseWriter, status int, msg string) {
	s.writeJSON(w, status, map[string]string{"error": msg})
}

func (s *Server) withRateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && s.limiter != nil {
			allowed, retry := s.limiter.allow(clientIP(r, s.cfg.TrustProxyHeaders), time.Now())
			if !allowed {
				w.Header().Set("Retry-After", strconv.Itoa(retry))
				s.writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := s.cfg.AllowedOrigins
		if origin == "" {
			origin = "*"
		}
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// parseActivityFilter reads bounty_id, cert_id, actor and kind. It writes a 400 and returns false on bad input.
func (s *Server) parseActivityFilter(w http.ResponseWriter, r *http.Request) (store.ActivityFilter, bool) {
	q := r.URL.Query()
	filter := store.ActivityFilter{
		Actor: strings.TrimSpace(q.Get("actor")),
		Kind:  strings.TrimSpace(q.Get("kind")),
	}
	for _, p := range []struct {
		name string
		dst  *int64
	}{{"bounty_id", &filter.BountyID}, {"cert_id", &filter.CertID}} {
		raw := strings.TrimSpace(q.Get(p.name))
		if raw == "" {
			continue
		}
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			s.writeError(w, http.StatusBadRequest, "invalid "+p.name)
			return filter, false
		}
		*p.dst = id
	}
	return filter, true
}

func (s *Server) handleListActivity(w http.ResponseWriter, r *http.Request) {
	filter, ok := s.parseActivityFilter(w, r)
	if !ok {
		return
	}
	offset, limit := parsePagination(r)
	filter.Limit, filter.Offset = limit, offset
	items, total, err := s.store.ListActivity(r.Context(), filter)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to list activity")
		return
	}
	if items == nil {
		items = []models.ActivityEvent{}
	}
	s.writeJSON(w, http.StatusOK, map[string]any{
		"events": items,
		"total":  total,
		"limit":  limit,
		"offset": offset,
	})
}

func (s *Server) handleListChallenges(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.ChallengeFilter{
		Status:     strings.TrimSpace(q.Get("status")),
		Challenger: strings.TrimSpace(q.Get("challenger")),
	}
	if raw := strings.TrimSpace(q.Get("cert_id")); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			s.writeError(w, http.StatusBadRequest, "invalid cert_id")
			return
		}
		filter.CertID = id
	}
	if filter.Status != "" && !validChallengeStatus(filter.Status) {
		s.writeError(w, http.StatusBadRequest, "status must be Open, Upheld or Rejected")
		return
	}
	s.writeChallengePage(w, r, filter)
}

func (s *Server) writeChallengePage(w http.ResponseWriter, r *http.Request, filter store.ChallengeFilter) {
	items, err := s.store.ListChallenges(r.Context(), filter)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to list challenges")
		return
	}
	if items == nil {
		items = []models.CertificateChallenge{}
	}
	offset, limit := parsePagination(r)
	page, total := paginateSlice(items, offset, limit)
	s.writeJSON(w, http.StatusOK, map[string]any{
		"challenges": page,
		"total":      total,
		"limit":      limit,
		"offset":     offset,
	})
}

func (s *Server) handleGetChallenge(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		s.writeError(w, http.StatusBadRequest, "invalid challenge id")
		return
	}
	c, err := s.store.GetChallenge(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		s.writeError(w, http.StatusNotFound, "challenge not found")
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load challenge")
		return
	}
	s.writeJSON(w, http.StatusOK, c)
}

func validChallengeStatus(status string) bool {
	switch strings.ToLower(status) {
	case "open", "upheld", "rejected":
		return true
	}
	return false
}
