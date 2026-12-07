package store

import (
	"context"
	"sort"
	"strings"
	"sync"

	"github.com/Labquorum/labquorum-indexer/internal/models"
)

type MemoryStore struct {
	mu           sync.RWMutex
	lastLedger   int64
	reviewers    map[string]models.Reviewer
	stewards     map[string]models.DomainSteward
	bounties     map[int64]models.Bounty
	votes        map[int64]map[string]models.VerdictVote
	commitments  map[int64]map[string]models.VerdictCommitment
	certificates map[int64]models.Certificate
	challenges   map[int64]models.CertificateChallenge
	activity     map[string]models.ActivityEvent
	metadata     map[string]models.BountyMetadata
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		reviewers:    make(map[string]models.Reviewer),
		stewards:     make(map[string]models.DomainSteward),
		bounties:     make(map[int64]models.Bounty),
		votes:        make(map[int64]map[string]models.VerdictVote),
		commitments:  make(map[int64]map[string]models.VerdictCommitment),
		certificates: make(map[int64]models.Certificate),
		challenges:   make(map[int64]models.CertificateChallenge),
		activity:     make(map[string]models.ActivityEvent),
		metadata:     make(map[string]models.BountyMetadata),
	}
}

func (m *MemoryStore) GetLastLedger(_ context.Context) (int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastLedger, nil
}

func (m *MemoryStore) SetLastLedger(_ context.Context, ledger int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ledger > m.lastLedger {
		m.lastLedger = ledger
	}
	return nil
}

func (m *MemoryStore) UpsertReviewer(_ context.Context, r models.Reviewer) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reviewers[r.Address] = r
	return nil
}

func (m *MemoryStore) SetReviewerStatus(_ context.Context, address string, active bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.reviewers[address]
	if !ok {
		return ErrNotFound
	}
	r.Active = active
	m.reviewers[address] = r
	return nil
}

func (m *MemoryStore) UpdateReviewerAffiliation(_ context.Context, address string, affiliationHash string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.reviewers[address]
	if !ok {
		return ErrNotFound
	}
	r.AffiliationHash = affiliationHash
	m.reviewers[address] = r
	return nil
}

func (m *MemoryStore) IncrementReviewerStats(_ context.Context, address string, agreed bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.reviewers[address]
	if !ok {
		return ErrNotFound
	}
	r.VerdictsSubmitted++
	if agreed {
		r.QuorumAgreements++
	}
	m.reviewers[address] = r
	return nil
}

func (m *MemoryStore) GetReviewer(_ context.Context, address string) (*models.Reviewer, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.reviewers[address]
	if !ok {
		return nil, ErrNotFound
	}
	cp := r
	return &cp, nil
}

func (m *MemoryStore) ListReviewers(_ context.Context, domain string, activeOnly bool) ([]models.Reviewer, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]models.Reviewer, 0, len(m.reviewers))
	for _, r := range m.reviewers {
		if activeOnly && !r.Active {
			continue
		}
		if domain != "" && r.Domain != domain && r.Domain != "ALL" {
			continue
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Address < out[j].Address })
	return out, nil
}

func (m *MemoryStore) SetDomainSteward(_ context.Context, domain string, steward string, updatedAt int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if steward == "" {
		delete(m.stewards, domain)
		return nil
	}
	m.stewards[domain] = models.DomainSteward{
		Domain:    domain,
		Steward:   steward,
		UpdatedAt: updatedAt,
	}
	return nil
}

func (m *MemoryStore) ListDomainStewards(_ context.Context) ([]models.DomainSteward, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]models.DomainSteward, 0, len(m.stewards))
	for _, s := range m.stewards {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out, nil
}

func (m *MemoryStore) UpsertBounty(_ context.Context, b models.Bounty) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bounties[b.ID] = b
	return nil
}

func (m *MemoryStore) GetBounty(_ context.Context, id int64) (*models.Bounty, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.bounties[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := b
	return &cp, nil
}

func matchesBountyFilter(b models.Bounty, filter BountyFilter) bool {
	if filter.Status != "" && b.Status != filter.Status {
		return false
	}
	if filter.Domain != "" && b.Domain != filter.Domain {
		return false
	}
	if filter.Sponsor != "" && b.Sponsor != filter.Sponsor {
		return false
	}
	if filter.Claimant != "" && (b.Claimant == nil || *b.Claimant != filter.Claimant) {
		return false
	}
	return true
}

func (m *MemoryStore) ListBounties(_ context.Context, filter BountyFilter) ([]models.Bounty, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]models.Bounty, 0, len(m.bounties))
	for _, b := range m.bounties {
		if !matchesBountyFilter(b, filter) {
			continue
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out, nil
}

func (m *MemoryStore) SearchBounties(_ context.Context, query string, filter BountyFilter) ([]models.Bounty, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	q := strings.ToLower(strings.TrimSpace(query))
	out := make([]models.Bounty, 0, len(m.bounties))
	for _, b := range m.bounties {
		if !matchesBountyFilter(b, filter) {
			continue
		}
		if q != "" {
			meta := m.metadata[b.ArtifactHash]
			matched := strings.Contains(strings.ToLower(b.Title), q) ||
				strings.Contains(strings.ToLower(b.ArtifactHash), q) ||
				strings.Contains(strings.ToLower(b.Domain), q) ||
				strings.Contains(strings.ToLower(meta.DOI), q) ||
				strings.Contains(strings.ToLower(meta.Summary), q) ||
				strings.Contains(strings.ToLower(meta.RepoURL), q)
			if !matched {
				continue
			}
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out, nil
}

func (m *MemoryStore) UpsertVote(_ context.Context, v models.VerdictVote) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.votes[v.BountyID] == nil {
		m.votes[v.BountyID] = make(map[string]models.VerdictVote)
	}
	m.votes[v.BountyID][v.Reviewer] = v
	return nil
}

func (m *MemoryStore) ClearVotes(_ context.Context, bountyID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.votes, bountyID)
	delete(m.commitments, bountyID)
	return nil
}

func (m *MemoryStore) GetVotes(_ context.Context, bountyID int64) ([]models.VerdictVote, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byRev := m.votes[bountyID]
	out := make([]models.VerdictVote, 0, len(byRev))
	for _, v := range byRev {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CastAt < out[j].CastAt })
	return out, nil
}

func (m *MemoryStore) ListVotesByReviewer(_ context.Context, reviewer string) ([]models.VerdictVote, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []models.VerdictVote
	for _, byRev := range m.votes {
		if v, ok := byRev[reviewer]; ok {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CastAt > out[j].CastAt })
	return out, nil
}

func (m *MemoryStore) UpsertCommitment(_ context.Context, c models.VerdictCommitment) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.commitments[c.BountyID] == nil {
		m.commitments[c.BountyID] = make(map[string]models.VerdictCommitment)
	}
	m.commitments[c.BountyID][c.Reviewer] = c
	return nil
}

func (m *MemoryStore) DeleteCommitment(_ context.Context, bountyID int64, reviewer string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if byRev := m.commitments[bountyID]; byRev != nil {
		delete(byRev, reviewer)
	}
	return nil
}

func (m *MemoryStore) GetCommitments(_ context.Context, bountyID int64) ([]models.VerdictCommitment, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byRev := m.commitments[bountyID]
	out := make([]models.VerdictCommitment, 0, len(byRev))
	for _, c := range byRev {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CommittedAt != out[j].CommittedAt {
			return out[i].CommittedAt < out[j].CommittedAt
		}
		return out[i].Reviewer < out[j].Reviewer
	})
	return out, nil
}

func (m *MemoryStore) UpsertCertificate(_ context.Context, c models.Certificate) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.certificates[c.CertID] = c
	return nil
}

func (m *MemoryStore) SetCertificateDisputed(_ context.Context, certID int64, disputed bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.certificates[certID]
	if !ok {
		return ErrNotFound
	}
	c.Disputed = disputed
	m.certificates[certID] = c
	return nil
}

func (m *MemoryStore) GetCertificate(_ context.Context, certID int64) (*models.Certificate, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c, ok := m.certificates[certID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := c
	return &cp, nil
}

func (m *MemoryStore) ListCertificates(_ context.Context, filter CertificateFilter) ([]models.Certificate, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]models.Certificate, 0, len(m.certificates))
	for _, c := range m.certificates {
		if filter.ArtifactHash != "" && c.ArtifactHash != filter.ArtifactHash {
			continue
		}
		if filter.Domain != "" && c.Domain != filter.Domain {
			continue
		}
		if filter.Outcome != "" && c.Outcome != filter.Outcome {
			continue
		}
		if filter.Replicator != "" && c.Replicator != filter.Replicator {
			continue
		}
		if filter.Disputed != nil && c.Disputed != *filter.Disputed {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CertID > out[j].CertID })
	return out, nil
}

func (m *MemoryStore) UpsertMetadata(_ context.Context, meta models.BountyMetadata) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.metadata[meta.ArtifactHash] = meta
	return nil
}

func (m *MemoryStore) GetMetadata(_ context.Context, artifactHash string) (*models.BountyMetadata, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	meta, ok := m.metadata[artifactHash]
	if !ok {
		return nil, ErrNotFound
	}
	cp := meta
	return &cp, nil
}

func (m *MemoryStore) GetStats(_ context.Context) (models.ProtocolStats, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var stats models.ProtocolStats
	stats.LastLedger = m.lastLedger
	stats.TotalBounties = int64(len(m.bounties))
	stats.TotalCertificates = int64(len(m.certificates))
	for _, c := range m.certificates {
		if c.Disputed {
			stats.DisputedCertificates++
		}
	}
	stats.TotalChallenges = int64(len(m.challenges))
	for _, c := range m.challenges {
		switch c.Status {
		case "Open":
			stats.OpenChallenges++
		case "Upheld":
			stats.UpheldChallenges++
		case "Rejected":
			stats.RejectedChallenges++
		}
	}
	for _, b := range m.bounties {
		switch b.Status {
		case "Open", "Claimed", "Submitted":
			if b.Status == "Open" {
				stats.OpenBounties++
			}
			stats.TotalEscrowed += b.RewardAmount + b.ReviewerPool + b.ClaimBondHeld
		case "Finalized":
			stats.FinalizedBounties++
			stats.TotalPaidOut += b.RewardAmount + b.ReviewerPool
		}
	}
	for _, r := range m.reviewers {
		if r.Active {
			stats.ActiveReviewers++
		}
	}
	return stats, nil
}

func (m *MemoryStore) ListDomainSummaries(_ context.Context) ([]models.DomainSummary, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byDomain := make(map[string]*models.DomainSummary)
	ensure := func(domain string) *models.DomainSummary {
		s, ok := byDomain[domain]
		if !ok {
			s = &models.DomainSummary{Domain: domain}
			byDomain[domain] = s
		}
		return s
	}
	for _, b := range m.bounties {
		s := ensure(b.Domain)
		s.TotalBounties++
		switch b.Status {
		case "Open", "Claimed", "Submitted":
			if b.Status == "Open" {
				s.OpenBounties++
			}
			s.TotalEscrowed += b.RewardAmount + b.ReviewerPool + b.ClaimBondHeld
		case "Finalized":
			s.FinalizedBounties++
			s.TotalPaidOut += b.RewardAmount + b.ReviewerPool
		}
	}
	for _, c := range m.certificates {
		ensure(c.Domain).TotalCertificates++
	}
	for _, r := range m.reviewers {
		if r.Active {
			ensure(r.Domain).ActiveReviewers++
		}
	}
	out := make([]models.DomainSummary, 0, len(byDomain))
	for _, s := range byDomain {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out, nil
}

func (m *MemoryStore) UpsertChallenge(_ context.Context, c models.CertificateChallenge) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.challenges[c.ChallengeID] = c
	return nil
}

func (m *MemoryStore) ResolveChallenge(_ context.Context, challengeID int64, upheld bool, resolver string, resolvedAt int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.challenges[challengeID]
	if !ok {
		return ErrNotFound
	}
	c.Status = ChallengeStatusFor(upheld)
	c.Resolver = &resolver
	c.ResolvedAt = resolvedAt
	m.challenges[challengeID] = c
	return nil
}

func (m *MemoryStore) GetChallenge(_ context.Context, challengeID int64) (*models.CertificateChallenge, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c, ok := m.challenges[challengeID]
	if !ok {
		return nil, ErrNotFound
	}
	return &c, nil
}

func (m *MemoryStore) ListChallenges(_ context.Context, f ChallengeFilter) ([]models.CertificateChallenge, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]models.CertificateChallenge, 0, len(m.challenges))
	for _, c := range m.challenges {
		if f.CertID > 0 && c.CertID != f.CertID {
			continue
		}
		if f.Status != "" && !strings.EqualFold(c.Status, f.Status) {
			continue
		}
		if f.Challenger != "" && c.Challenger != f.Challenger {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChallengeID > out[j].ChallengeID })
	return out, nil
}

func (m *MemoryStore) RecordActivity(_ context.Context, a models.ActivityEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.activity[a.ID] = a
	return nil
}

func (m *MemoryStore) ListActivity(_ context.Context, f ActivityFilter) ([]models.ActivityEvent, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]models.ActivityEvent, 0, len(m.activity))
	for _, a := range m.activity {
		if f.BountyID > 0 && (a.BountyID == nil || *a.BountyID != f.BountyID) {
			continue
		}
		if f.CertID > 0 && (a.CertID == nil || *a.CertID != f.CertID) {
			continue
		}
		if f.Actor != "" && a.Actor != f.Actor {
			continue
		}
		if f.Kind != "" && a.Kind != f.Kind {
			continue
		}
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Ledger != out[j].Ledger {
			return out[i].Ledger > out[j].Ledger
		}
		return out[i].ID > out[j].ID
	})
	total := len(out)
	if f.Offset >= total {
		return []models.ActivityEvent{}, total, nil
	}
	out = out[f.Offset:]
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, total, nil
}

func (m *MemoryStore) SettleChallengeBond(_ context.Context, challengeID int64, recipient string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.challenges[challengeID]
	if !ok {
		return ErrNotFound
	}
	c.BondRecipient = &recipient
	m.challenges[challengeID] = c
	return nil
}
