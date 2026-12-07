package models

import "time"

type Reviewer struct {
	Address           string `json:"address"`
	Domain            string `json:"domain"`
	AffiliationHash   string `json:"affiliation_hash"`
	Active            bool   `json:"active"`
	VerdictsSubmitted int64  `json:"verdicts_submitted"`
	QuorumAgreements  int64  `json:"quorum_agreements"`
	RegisteredAt      int64  `json:"registered_at"`
}

type DomainSteward struct {
	Domain    string `json:"domain"`
	Steward   string `json:"steward"`
	UpdatedAt int64  `json:"updated_at"`
}

type Bounty struct {
	ID                int64   `json:"id"`
	Sponsor           string  `json:"sponsor"`
	Title             string  `json:"title"`
	ArtifactHash      string  `json:"artifact_hash"`
	RubricURI         string  `json:"rubric_uri"`
	Domain            string  `json:"domain"`
	RewardAmount      int64   `json:"reward_amount"`
	ReviewerPool      int64   `json:"reviewer_pool"`
	RequiredQuorum    int32   `json:"required_quorum"`
	ClaimDeadline     int64   `json:"claim_deadline"`
	Status            string  `json:"status"`
	Claimant          *string `json:"claimant,omitempty"`
	ClaimBondHeld     int64   `json:"claim_bond_held"`
	ClaimExpiresAt    int64   `json:"claim_expires_at"`
	ReportHash        *string `json:"report_hash,omitempty"`
	ReportURI         *string `json:"report_uri,omitempty"`
	ReviewExpiresAt   int64   `json:"review_expires_at"`
	ReproducedVotes   int32   `json:"reproduced_votes"`
	FailedVotes       int32   `json:"failed_votes"`
	InconclusiveVotes int32   `json:"inconclusive_votes"`
	FinalOutcome      *string `json:"final_outcome,omitempty"`
	CertificateID     *int64  `json:"certificate_id,omitempty"`
	CreatedAt         int64   `json:"created_at"`
}

type VerdictVote struct {
	BountyID  int64  `json:"bounty_id"`
	Reviewer  string `json:"reviewer"`
	Verdict   string `json:"verdict"`
	NotesHash string `json:"notes_hash"`
	CastAt    int64  `json:"cast_at"`
}

type VerdictCommitment struct {
	BountyID    int64  `json:"bounty_id"`
	Reviewer    string `json:"reviewer"`
	Commitment  string `json:"commitment"`
	CommittedAt int64  `json:"committed_at"`
}

type Certificate struct {
	CertID       int64  `json:"cert_id"`
	BountyID     int64  `json:"bounty_id"`
	ArtifactHash string `json:"artifact_hash"`
	TargetURI    string `json:"target_uri"`
	ReportHash   string `json:"report_hash"`
	ReportURI    string `json:"report_uri"`
	Domain       string `json:"domain"`
	Replicator   string `json:"replicator"`
	Outcome      string `json:"outcome"`
	QuorumVotes  int32  `json:"quorum_votes"`
	IssuedAt     int64  `json:"issued_at"`
	Disputed     bool   `json:"disputed"`
}

type BountyMetadata struct {
	ArtifactHash      string    `json:"artifact_hash"`
	DOI               string    `json:"doi"`
	RepoURL           string    `json:"repo_url"`
	Summary           string    `json:"summary"`
	ReproductionSteps string    `json:"reproduction_steps"`
	CreatedAt         time.Time `json:"created_at"`
}

type BountyDetail struct {
	Bounty             Bounty              `json:"bounty"`
	Votes              []VerdictVote       `json:"votes"`
	Commitments        []VerdictCommitment `json:"commitments"`
	PendingCommitments int                 `json:"pending_commitments"`
	Certificate        *Certificate        `json:"certificate,omitempty"`
	Metadata           *BountyMetadata     `json:"metadata,omitempty"`
}

type ProtocolStats struct {
	TotalBounties     int64 `json:"total_bounties"`
	OpenBounties      int64 `json:"open_bounties"`
	FinalizedBounties int64 `json:"finalized_bounties"`
	TotalCertificates int64 `json:"total_certificates"`
	ActiveReviewers   int64 `json:"active_reviewers"`
	TotalEscrowed     int64 `json:"total_escrowed"`
	TotalPaidOut      int64 `json:"total_paid_out"`
	LastLedger        int64 `json:"last_ledger"`
	// Certificate challenge counters.
	DisputedCertificates int64 `json:"disputed_certificates"`
	TotalChallenges      int64 `json:"total_challenges"`
	OpenChallenges       int64 `json:"open_challenges"`
	UpheldChallenges     int64 `json:"upheld_challenges"`
	RejectedChallenges   int64 `json:"rejected_challenges"`
}

type ReviewerStats struct {
	Reviewer         Reviewer      `json:"reviewer"`
	AgreementRatePct float64       `json:"agreement_rate_pct"`
	VerdictsIndexed  int           `json:"verdicts_indexed"`
	RecentVerdicts   []VerdictVote `json:"recent_verdicts"`
}

type ReviewerLeaderboardEntry struct {
	Reviewer         Reviewer `json:"reviewer"`
	AgreementRatePct float64  `json:"agreement_rate_pct"`
}

type DomainSummary struct {
	Domain            string `json:"domain"`
	TotalBounties     int64  `json:"total_bounties"`
	OpenBounties      int64  `json:"open_bounties"`
	FinalizedBounties int64  `json:"finalized_bounties"`
	TotalCertificates int64  `json:"total_certificates"`
	ActiveReviewers   int64  `json:"active_reviewers"`
	TotalEscrowed     int64  `json:"total_escrowed"`
	TotalPaidOut      int64  `json:"total_paid_out"`
}

// CertificateChallenge is a public, evidence-backed challenge against a certificate.
type CertificateChallenge struct {
	ChallengeID  int64   `json:"challenge_id"`
	CertID       int64   `json:"cert_id"`
	Challenger   string  `json:"challenger"`
	EvidenceHash string  `json:"evidence_hash"`
	EvidenceURI  string  `json:"evidence_uri"`
	OpenedAt     int64   `json:"opened_at"`
	Status       string  `json:"status"`
	Resolver     *string `json:"resolver,omitempty"`
	ResolvedAt   int64   `json:"resolved_at"`
	// BondAmount is the bond the challenger locked, in token stroops (0 if none).
	BondAmount int64 `json:"bond_amount"`
	// BondRecipient is who received the bond at resolution: the challenger if upheld, the replicator if rejected.
	BondRecipient *string `json:"bond_recipient,omitempty"`
}

// ReplicatorProfile is a public portfolio of a replicator's certificates and earnings.
type ReplicatorProfile struct {
	Address           string        `json:"address"`
	CertificatesTotal int           `json:"certificates_total"`
	Reproduced        int           `json:"reproduced"`
	FailedToReproduce int           `json:"failed_to_reproduce"`
	Disputed          int           `json:"disputed"`
	TotalEarned       int64         `json:"total_earned"`
	Domains           []string      `json:"domains"`
	FirstCertifiedAt  int64         `json:"first_certified_at"`
	LastCertifiedAt   int64         `json:"last_certified_at"`
	Certificates      []Certificate `json:"certificates,omitempty"`
}

// ActivityEvent is one indexed contract event, flattened for timelines.
type ActivityEvent struct {
	ID          string `json:"id"`
	Ledger      int64  `json:"ledger"`
	At          int64  `json:"at"`
	Kind        string `json:"kind"`
	Contract    string `json:"contract,omitempty"`
	BountyID    *int64 `json:"bounty_id,omitempty"`
	CertID      *int64 `json:"cert_id,omitempty"`
	ChallengeID *int64 `json:"challenge_id,omitempty"`
	Actor       string `json:"actor,omitempty"`
	Domain      string `json:"domain,omitempty"`
	Amount      int64  `json:"amount,omitempty"`
	Detail      string `json:"detail,omitempty"`
}
