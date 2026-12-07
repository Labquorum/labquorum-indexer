package store

import (
	"context"
	"errors"

	"github.com/Labquorum/labquorum-indexer/internal/models"
)

var ErrNotFound = errors.New("record not found")

// ChallengeStatusFor maps a resolution outcome to its stored status label.
func ChallengeStatusFor(upheld bool) string {
	if upheld {
		return "Upheld"
	}
	return "Rejected"
}

type BountyFilter struct {
	Status   string
	Domain   string
	Sponsor  string
	Claimant string
}

type CertificateFilter struct {
	ArtifactHash string
	Domain       string
	Outcome      string
	Replicator   string
	Disputed     *bool
}

// ActivityFilter narrows the activity feed. Zero values mean "any".
// Actor matches the event's actor address. Limit <= 0 means no limit.
type ActivityFilter struct {
	BountyID int64
	CertID   int64
	Actor    string
	Kind     string
	Limit    int
	Offset   int
}

type ChallengeFilter struct {
	CertID     int64
	Status     string
	Challenger string
}

type Store interface {
	GetLastLedger(ctx context.Context) (int64, error)
	SetLastLedger(ctx context.Context, ledger int64) error

	UpsertReviewer(ctx context.Context, r models.Reviewer) error
	SetReviewerStatus(ctx context.Context, address string, active bool) error
	UpdateReviewerAffiliation(ctx context.Context, address string, affiliationHash string) error
	IncrementReviewerStats(ctx context.Context, address string, agreed bool) error
	GetReviewer(ctx context.Context, address string) (*models.Reviewer, error)
	ListReviewers(ctx context.Context, domain string, activeOnly bool) ([]models.Reviewer, error)
	SetDomainSteward(ctx context.Context, domain string, steward string, updatedAt int64) error
	ListDomainStewards(ctx context.Context) ([]models.DomainSteward, error)

	UpsertBounty(ctx context.Context, b models.Bounty) error
	GetBounty(ctx context.Context, id int64) (*models.Bounty, error)
	ListBounties(ctx context.Context, filter BountyFilter) ([]models.Bounty, error)
	SearchBounties(ctx context.Context, query string, filter BountyFilter) ([]models.Bounty, error)

	UpsertVote(ctx context.Context, v models.VerdictVote) error
	ClearVotes(ctx context.Context, bountyID int64) error
	GetVotes(ctx context.Context, bountyID int64) ([]models.VerdictVote, error)
	ListVotesByReviewer(ctx context.Context, reviewer string) ([]models.VerdictVote, error)

	UpsertCommitment(ctx context.Context, c models.VerdictCommitment) error
	DeleteCommitment(ctx context.Context, bountyID int64, reviewer string) error
	GetCommitments(ctx context.Context, bountyID int64) ([]models.VerdictCommitment, error)

	UpsertCertificate(ctx context.Context, c models.Certificate) error
	SetCertificateDisputed(ctx context.Context, certID int64, disputed bool) error
	GetCertificate(ctx context.Context, certID int64) (*models.Certificate, error)
	ListCertificates(ctx context.Context, filter CertificateFilter) ([]models.Certificate, error)

	UpsertChallenge(ctx context.Context, c models.CertificateChallenge) error
	ResolveChallenge(ctx context.Context, challengeID int64, upheld bool, resolver string, resolvedAt int64) error
	SettleChallengeBond(ctx context.Context, challengeID int64, recipient string) error
	GetChallenge(ctx context.Context, challengeID int64) (*models.CertificateChallenge, error)
	ListChallenges(ctx context.Context, filter ChallengeFilter) ([]models.CertificateChallenge, error)

	RecordActivity(ctx context.Context, a models.ActivityEvent) error
	ListActivity(ctx context.Context, filter ActivityFilter) ([]models.ActivityEvent, int, error)

	UpsertMetadata(ctx context.Context, m models.BountyMetadata) error
	GetMetadata(ctx context.Context, artifactHash string) (*models.BountyMetadata, error)

	GetStats(ctx context.Context) (models.ProtocolStats, error)
	ListDomainSummaries(ctx context.Context) ([]models.DomainSummary, error)
}
