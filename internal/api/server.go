package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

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
	s := &Server{
		cfg:     cfg,
		store:   st,
		logger:  logger,
		mux:     http.NewServeMux(),
		limiter: newPostRateLimiter(30, time.Minute),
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
	s.mux.HandleFunc("GET /api/v1/stats", s.handleStats)
	s.mux.HandleFunc("GET /api/v1/bounties", s.handleListBounties)
	s.mux.HandleFunc("GET /api/v1/bounties/search", s.handleSearchBounties)
	s.mux.HandleFunc("GET /api/v1/bounties/{id}", s.handleGetBounty)
	s.mux.HandleFunc("POST /api/v1/bounties/metadata", s.handleUpsertMetadata)
	s.mux.HandleFunc("GET /api/v1/certificates", s.handleListCertificates)
	s.mux.HandleFunc("GET /api/v1/certificates/feed.json", s.handleCertificatesFeed)
	s.mux.HandleFunc("GET /api/v1/certificates/{id}", s.handleGetCertificate)
	s.mux.HandleFunc("GET /api/v1/certificates/by-artifact/{hash}", s.handleCertsByArtifact)
	s.mux.HandleFunc("GET /api/v1/reviewers", s.handleListReviewers)
	s.mux.HandleFunc("GET /api/v1/reviewers/{address}", s.handleGetReviewer)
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
	if err != nil {
		votes = []models.VerdictVote{}
	}
	if votes == nil {
		votes = []models.VerdictVote{}
	}

	var cert *models.Certificate
	if bounty.CertificateID != nil {
		if c, err := s.store.GetCertificate(r.Context(), *bounty.CertificateID); err == nil {
			cert = c
		}
	}

	meta, _ := s.store.GetMetadata(r.Context(), bounty.ArtifactHash)

	s.writeJSON(w, http.StatusOK, models.BountyDetail{
		Bounty:      *bounty,
		Votes:       votes,
		Certificate: cert,
		Metadata:    meta,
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

func (s *Server) handleListCertificates(w http.ResponseWriter, r *http.Request) {
	hash := strings.TrimPrefix(strings.ToLower(r.URL.Query().Get("artifact_hash")), "0x")
	certs, err := s.store.ListCertificates(r.Context(), hash)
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

func (s *Server) handleCertificatesFeed(w http.ResponseWriter, r *http.Request) {
	certs, err := s.store.ListCertificates(r.Context(), "")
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
	certs, err := s.store.ListCertificates(r.Context(), hash)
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

func (s *Server) handleGetReviewer(w http.ResponseWriter, r *http.Request) {
	addr := r.PathValue("address")
	rev, err := s.store.GetReviewer(r.Context(), addr)
	if errors.Is(err, store.ErrNotFound) {
		s.writeError(w, http.StatusNotFound, "reviewer not found")
		return
	}
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load reviewer")
		return
	}
	s.writeJSON(w, http.StatusOK, rev)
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
	certs, _ := s.store.ListCertificates(r.Context(), digest)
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
			allowed, retry := s.limiter.allow(clientIP(r), time.Now())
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
