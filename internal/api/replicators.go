package api

import (
	"context"
	"net/http"
	"sort"
	"strings"

	"github.com/Labquorum/labquorum-indexer/internal/models"
	"github.com/Labquorum/labquorum-indexer/internal/store"
)

// buildReplicatorProfiles groups certificates by replicator. rewardFor returns the
// reward paid for a bounty (0 if unknown); disputed certificates still count as
// earned because challenges never claw back funds.
func buildReplicatorProfiles(certs []models.Certificate, rewardFor func(bountyID int64) int64, withCerts bool) map[string]*models.ReplicatorProfile {
	out := make(map[string]*models.ReplicatorProfile)
	domains := make(map[string]map[string]struct{})
	for _, c := range certs {
		if c.Replicator == "" {
			continue
		}
		p, ok := out[c.Replicator]
		if !ok {
			p = &models.ReplicatorProfile{Address: c.Replicator, Domains: []string{}}
			out[c.Replicator] = p
			domains[c.Replicator] = map[string]struct{}{}
		}
		p.CertificatesTotal++
		switch c.Outcome {
		case "Reproduced":
			p.Reproduced++
		case "FailedToReproduce":
			p.FailedToReproduce++
		}
		if c.Disputed {
			p.Disputed++
		}
		p.TotalEarned += rewardFor(c.BountyID)
		if c.Domain != "" {
			domains[c.Replicator][c.Domain] = struct{}{}
		}
		if p.FirstCertifiedAt == 0 || (c.IssuedAt > 0 && c.IssuedAt < p.FirstCertifiedAt) {
			p.FirstCertifiedAt = c.IssuedAt
		}
		if c.IssuedAt > p.LastCertifiedAt {
			p.LastCertifiedAt = c.IssuedAt
		}
		if withCerts {
			p.Certificates = append(p.Certificates, c)
		}
	}
	for addr, p := range out {
		for d := range domains[addr] {
			p.Domains = append(p.Domains, d)
		}
		sort.Strings(p.Domains)
		sort.Slice(p.Certificates, func(i, j int) bool { return p.Certificates[i].CertID > p.Certificates[j].CertID })
	}
	return out
}

func (s *Server) bountyRewardLookup(ctx context.Context) func(int64) int64 {
	cache := make(map[int64]int64)
	return func(id int64) int64 {
		if v, ok := cache[id]; ok {
			return v
		}
		var reward int64
		if b, err := s.store.GetBounty(ctx, id); err == nil && b.Status == "Finalized" {
			reward = b.RewardAmount
		}
		cache[id] = reward
		return reward
	}
}

func (s *Server) handleGetReplicator(w http.ResponseWriter, r *http.Request) {
	addr := strings.TrimSpace(r.PathValue("address"))
	if addr == "" {
		s.writeError(w, http.StatusBadRequest, "invalid replicator address")
		return
	}
	certs, err := s.store.ListCertificates(r.Context(), store.CertificateFilter{Replicator: addr})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load replicator certificates")
		return
	}
	profiles := buildReplicatorProfiles(certs, s.bountyRewardLookup(r.Context()), true)
	p, ok := profiles[addr]
	if !ok {
		s.writeError(w, http.StatusNotFound, "no certificates indexed for replicator")
		return
	}
	s.writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleReplicatorLeaderboard(w http.ResponseWriter, r *http.Request) {
	certs, err := s.store.ListCertificates(r.Context(), store.CertificateFilter{
		Domain: strings.TrimSpace(r.URL.Query().Get("domain")),
	})
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to load replicator leaderboard")
		return
	}
	profiles := buildReplicatorProfiles(certs, s.bountyRewardLookup(r.Context()), false)
	entries := make([]models.ReplicatorProfile, 0, len(profiles))
	for _, p := range profiles {
		entries = append(entries, *p)
	}
	// Rank by undisputed certificates, then earnings, then recency.
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if ac, bc := a.CertificatesTotal-a.Disputed, b.CertificatesTotal-b.Disputed; ac != bc {
			return ac > bc
		}
		if a.TotalEarned != b.TotalEarned {
			return a.TotalEarned > b.TotalEarned
		}
		if a.LastCertifiedAt != b.LastCertifiedAt {
			return a.LastCertifiedAt > b.LastCertifiedAt
		}
		return a.Address < b.Address
	})
	offset, limit := parsePagination(r)
	page, total := paginateSlice(entries, offset, limit)
	s.writeJSON(w, http.StatusOK, map[string]any{
		"replicators": page,
		"total":       total,
		"limit":       limit,
		"offset":      offset,
	})
}
