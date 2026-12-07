package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Labquorum/labquorum-indexer/internal/models"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, databaseURL string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

func (p *PostgresStore) Close() {
	p.pool.Close()
}

func (p *PostgresStore) Migrate(ctx context.Context, sqlText string) error {
	_, err := p.pool.Exec(ctx, sqlText)
	if err != nil {
		return fmt.Errorf("run migrations: %w", err)
	}
	return nil
}

func (p *PostgresStore) GetLastLedger(ctx context.Context) (int64, error) {
	var ledger int64
	err := p.pool.QueryRow(ctx, `SELECT last_ledger FROM indexer_state WHERE id = 1`).Scan(&ledger)
	if err != nil {
		return 0, fmt.Errorf("get last ledger: %w", err)
	}
	return ledger, nil
}

func (p *PostgresStore) SetLastLedger(ctx context.Context, ledger int64) error {
	_, err := p.pool.Exec(ctx, `
		UPDATE indexer_state
		SET last_ledger = GREATEST(last_ledger, $1), updated_at = NOW()
		WHERE id = 1`, ledger)
	if err != nil {
		return fmt.Errorf("set last ledger: %w", err)
	}
	return nil
}

func (p *PostgresStore) UpsertReviewer(ctx context.Context, r models.Reviewer) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO reviewers (address, domain, affiliation_hash, active, verdicts_submitted, quorum_agreements, registered_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
		ON CONFLICT (address) DO UPDATE SET
			domain = EXCLUDED.domain,
			affiliation_hash = EXCLUDED.affiliation_hash,
			active = EXCLUDED.active,
			verdicts_submitted = EXCLUDED.verdicts_submitted,
			quorum_agreements = EXCLUDED.quorum_agreements,
			registered_at = CASE WHEN reviewers.registered_at = 0 THEN EXCLUDED.registered_at ELSE reviewers.registered_at END,
			updated_at = NOW()`,
		r.Address, r.Domain, r.AffiliationHash, r.Active, r.VerdictsSubmitted, r.QuorumAgreements, r.RegisteredAt)
	if err != nil {
		return fmt.Errorf("upsert reviewer: %w", err)
	}
	return nil
}

func (p *PostgresStore) SetReviewerStatus(ctx context.Context, address string, active bool) error {
	tag, err := p.pool.Exec(ctx, `UPDATE reviewers SET active = $2, updated_at = NOW() WHERE address = $1`, address, active)
	if err != nil {
		return fmt.Errorf("set reviewer status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PostgresStore) UpdateReviewerAffiliation(ctx context.Context, address string, affiliationHash string) error {
	tag, err := p.pool.Exec(ctx, `UPDATE reviewers SET affiliation_hash = $2, updated_at = NOW() WHERE address = $1`, address, affiliationHash)
	if err != nil {
		return fmt.Errorf("update reviewer affiliation: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PostgresStore) IncrementReviewerStats(ctx context.Context, address string, agreed bool) error {
	inc := int64(0)
	if agreed {
		inc = 1
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE reviewers
		SET verdicts_submitted = verdicts_submitted + 1,
			quorum_agreements = quorum_agreements + $2,
			updated_at = NOW()
		WHERE address = $1`, address, inc)
	if err != nil {
		return fmt.Errorf("increment reviewer stats: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PostgresStore) GetReviewer(ctx context.Context, address string) (*models.Reviewer, error) {
	var r models.Reviewer
	err := p.pool.QueryRow(ctx, `
		SELECT address, domain, affiliation_hash, active, verdicts_submitted, quorum_agreements, registered_at
		FROM reviewers WHERE address = $1`, address).Scan(
		&r.Address, &r.Domain, &r.AffiliationHash, &r.Active, &r.VerdictsSubmitted, &r.QuorumAgreements, &r.RegisteredAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get reviewer: %w", err)
	}
	return &r, nil
}

func (p *PostgresStore) ListReviewers(ctx context.Context, domain string, activeOnly bool) ([]models.Reviewer, error) {
	var clauses []string
	var args []any
	if activeOnly {
		clauses = append(clauses, "active = TRUE")
	}
	if domain != "" {
		args = append(args, domain)
		clauses = append(clauses, fmt.Sprintf("(domain = $%d OR domain = 'ALL')", len(args)))
	}
	query := `SELECT address, domain, affiliation_hash, active, verdicts_submitted, quorum_agreements, registered_at FROM reviewers`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY address ASC"

	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list reviewers: %w", err)
	}
	defer rows.Close()

	var out []models.Reviewer
	for rows.Next() {
		var r models.Reviewer
		if err := rows.Scan(&r.Address, &r.Domain, &r.AffiliationHash, &r.Active, &r.VerdictsSubmitted, &r.QuorumAgreements, &r.RegisteredAt); err != nil {
			return nil, fmt.Errorf("scan reviewer: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PostgresStore) SetDomainSteward(ctx context.Context, domain string, steward string, updatedAt int64) error {
	if steward == "" {
		_, err := p.pool.Exec(ctx, `DELETE FROM domain_stewards WHERE domain = $1`, domain)
		if err != nil {
			return fmt.Errorf("delete domain steward: %w", err)
		}
		return nil
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO domain_stewards (domain, steward, updated_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (domain) DO UPDATE SET
			steward = EXCLUDED.steward,
			updated_at = EXCLUDED.updated_at`,
		domain, steward, updatedAt)
	if err != nil {
		return fmt.Errorf("upsert domain steward: %w", err)
	}
	return nil
}

func (p *PostgresStore) ListDomainStewards(ctx context.Context) ([]models.DomainSteward, error) {
	rows, err := p.pool.Query(ctx, `SELECT domain, steward, updated_at FROM domain_stewards ORDER BY domain ASC`)
	if err != nil {
		return nil, fmt.Errorf("list domain stewards: %w", err)
	}
	defer rows.Close()

	var out []models.DomainSteward
	for rows.Next() {
		var s models.DomainSteward
		if err := rows.Scan(&s.Domain, &s.Steward, &s.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan domain steward: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *PostgresStore) UpsertBounty(ctx context.Context, b models.Bounty) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO bounties (
			id, sponsor, title, artifact_hash, rubric_uri, domain, reward_amount, reviewer_pool,
			required_quorum, claim_deadline, status, claimant, claim_bond_held, claim_expires_at,
			report_hash, report_uri, review_expires_at, reproduced_votes, failed_votes,
			inconclusive_votes, final_outcome, certificate_id, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8,
			$9, $10, $11, $12, $13, $14,
			$15, $16, $17, $18, $19,
			$20, $21, $22, $23, NOW()
		)
		ON CONFLICT (id) DO UPDATE SET
			title = CASE WHEN EXCLUDED.title <> '' THEN EXCLUDED.title ELSE bounties.title END,
			rubric_uri = CASE WHEN EXCLUDED.rubric_uri <> '' THEN EXCLUDED.rubric_uri ELSE bounties.rubric_uri END,
			reward_amount = EXCLUDED.reward_amount,
			reviewer_pool = EXCLUDED.reviewer_pool,
			claim_deadline = EXCLUDED.claim_deadline,
			status = EXCLUDED.status,
			claimant = EXCLUDED.claimant,
			claim_bond_held = EXCLUDED.claim_bond_held,
			claim_expires_at = EXCLUDED.claim_expires_at,
			report_hash = EXCLUDED.report_hash,
			report_uri = EXCLUDED.report_uri,
			review_expires_at = EXCLUDED.review_expires_at,
			reproduced_votes = EXCLUDED.reproduced_votes,
			failed_votes = EXCLUDED.failed_votes,
			inconclusive_votes = EXCLUDED.inconclusive_votes,
			final_outcome = EXCLUDED.final_outcome,
			certificate_id = EXCLUDED.certificate_id,
			updated_at = NOW()`,
		b.ID, b.Sponsor, b.Title, b.ArtifactHash, b.RubricURI, b.Domain, b.RewardAmount, b.ReviewerPool,
		b.RequiredQuorum, b.ClaimDeadline, b.Status, b.Claimant, b.ClaimBondHeld, b.ClaimExpiresAt,
		b.ReportHash, b.ReportURI, b.ReviewExpiresAt, b.ReproducedVotes, b.FailedVotes,
		b.InconclusiveVotes, b.FinalOutcome, b.CertificateID, b.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert bounty: %w", err)
	}
	return nil
}

func (p *PostgresStore) GetBounty(ctx context.Context, id int64) (*models.Bounty, error) {
	var b models.Bounty
	err := p.pool.QueryRow(ctx, `
		SELECT id, sponsor, title, artifact_hash, rubric_uri, domain, reward_amount, reviewer_pool,
			required_quorum, claim_deadline, status, claimant, claim_bond_held, claim_expires_at,
			report_hash, report_uri, review_expires_at, reproduced_votes, failed_votes,
			inconclusive_votes, final_outcome, certificate_id, created_at
		FROM bounties WHERE id = $1`, id).Scan(
		&b.ID, &b.Sponsor, &b.Title, &b.ArtifactHash, &b.RubricURI, &b.Domain, &b.RewardAmount, &b.ReviewerPool,
		&b.RequiredQuorum, &b.ClaimDeadline, &b.Status, &b.Claimant, &b.ClaimBondHeld, &b.ClaimExpiresAt,
		&b.ReportHash, &b.ReportURI, &b.ReviewExpiresAt, &b.ReproducedVotes, &b.FailedVotes,
		&b.InconclusiveVotes, &b.FinalOutcome, &b.CertificateID, &b.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get bounty: %w", err)
	}
	return &b, nil
}

func buildBountyFilter(prefix string, filter BountyFilter) ([]string, []any) {
	var clauses []string
	var args []any
	addClause := func(col, val string) {
		if val == "" {
			return
		}
		args = append(args, val)
		clauses = append(clauses, fmt.Sprintf("%s%s = $%d", prefix, col, len(args)))
	}
	addClause("status", filter.Status)
	addClause("domain", filter.Domain)
	addClause("sponsor", filter.Sponsor)
	addClause("claimant", filter.Claimant)
	return clauses, args
}

func scanBounties(rows pgx.Rows) ([]models.Bounty, error) {
	var out []models.Bounty
	for rows.Next() {
		var b models.Bounty
		if err := rows.Scan(
			&b.ID, &b.Sponsor, &b.Title, &b.ArtifactHash, &b.RubricURI, &b.Domain, &b.RewardAmount, &b.ReviewerPool,
			&b.RequiredQuorum, &b.ClaimDeadline, &b.Status, &b.Claimant, &b.ClaimBondHeld, &b.ClaimExpiresAt,
			&b.ReportHash, &b.ReportURI, &b.ReviewExpiresAt, &b.ReproducedVotes, &b.FailedVotes,
			&b.InconclusiveVotes, &b.FinalOutcome, &b.CertificateID, &b.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan bounty: %w", err)
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

const bountySelectColumns = `b.id, b.sponsor, b.title, b.artifact_hash, b.rubric_uri, b.domain, b.reward_amount, b.reviewer_pool,
		b.required_quorum, b.claim_deadline, b.status, b.claimant, b.claim_bond_held, b.claim_expires_at,
		b.report_hash, b.report_uri, b.review_expires_at, b.reproduced_votes, b.failed_votes,
		b.inconclusive_votes, b.final_outcome, b.certificate_id, b.created_at`

func (p *PostgresStore) ListBounties(ctx context.Context, filter BountyFilter) ([]models.Bounty, error) {
	clauses, args := buildBountyFilter("b.", filter)
	query := "SELECT " + bountySelectColumns + " FROM bounties b"
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY b.id DESC"

	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list bounties: %w", err)
	}
	defer rows.Close()
	return scanBounties(rows)
}

func (p *PostgresStore) SearchBounties(ctx context.Context, query string, filter BountyFilter) ([]models.Bounty, error) {
	clauses, args := buildBountyFilter("b.", filter)
	if q := strings.TrimSpace(query); q != "" {
		args = append(args, "%"+q+"%")
		n := len(args)
		clauses = append(clauses, fmt.Sprintf(
			"(b.title ILIKE $%d OR b.artifact_hash ILIKE $%d OR b.domain ILIKE $%d OR COALESCE(m.doi, '') ILIKE $%d OR COALESCE(m.summary, '') ILIKE $%d OR COALESCE(m.repo_url, '') ILIKE $%d)",
			n, n, n, n, n, n,
		))
	}
	sqlText := "SELECT " + bountySelectColumns + " FROM bounties b LEFT JOIN bounty_metadata m ON m.artifact_hash = b.artifact_hash"
	if len(clauses) > 0 {
		sqlText += " WHERE " + strings.Join(clauses, " AND ")
	}
	sqlText += " ORDER BY b.id DESC"

	rows, err := p.pool.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, fmt.Errorf("search bounties: %w", err)
	}
	defer rows.Close()
	return scanBounties(rows)
}

func (p *PostgresStore) UpsertVote(ctx context.Context, v models.VerdictVote) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO verdict_votes (bounty_id, reviewer, verdict, notes_hash, cast_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (bounty_id, reviewer) DO UPDATE SET
			verdict = EXCLUDED.verdict,
			notes_hash = EXCLUDED.notes_hash,
			cast_at = EXCLUDED.cast_at`,
		v.BountyID, v.Reviewer, v.Verdict, v.NotesHash, v.CastAt)
	if err != nil {
		return fmt.Errorf("upsert vote: %w", err)
	}
	return nil
}

func (p *PostgresStore) ClearVotes(ctx context.Context, bountyID int64) error {
	if _, err := p.pool.Exec(ctx, `DELETE FROM verdict_votes WHERE bounty_id = $1`, bountyID); err != nil {
		return fmt.Errorf("clear votes: %w", err)
	}
	if _, err := p.pool.Exec(ctx, `DELETE FROM verdict_commitments WHERE bounty_id = $1`, bountyID); err != nil {
		return fmt.Errorf("clear commitments: %w", err)
	}
	return nil
}

func scanVotes(rows pgx.Rows) ([]models.VerdictVote, error) {
	var out []models.VerdictVote
	for rows.Next() {
		var v models.VerdictVote
		if err := rows.Scan(&v.BountyID, &v.Reviewer, &v.Verdict, &v.NotesHash, &v.CastAt); err != nil {
			return nil, fmt.Errorf("scan vote: %w", err)
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (p *PostgresStore) GetVotes(ctx context.Context, bountyID int64) ([]models.VerdictVote, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT bounty_id, reviewer, verdict, notes_hash, cast_at
		FROM verdict_votes WHERE bounty_id = $1 ORDER BY cast_at ASC`, bountyID)
	if err != nil {
		return nil, fmt.Errorf("get votes: %w", err)
	}
	defer rows.Close()
	return scanVotes(rows)
}

func (p *PostgresStore) ListVotesByReviewer(ctx context.Context, reviewer string) ([]models.VerdictVote, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT bounty_id, reviewer, verdict, notes_hash, cast_at
		FROM verdict_votes WHERE reviewer = $1 ORDER BY cast_at DESC LIMIT 25`, reviewer)
	if err != nil {
		return nil, fmt.Errorf("list votes by reviewer: %w", err)
	}
	defer rows.Close()
	return scanVotes(rows)
}

func (p *PostgresStore) UpsertCommitment(ctx context.Context, c models.VerdictCommitment) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO verdict_commitments (bounty_id, reviewer, commitment, committed_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (bounty_id, reviewer) DO UPDATE SET
			commitment = EXCLUDED.commitment,
			committed_at = EXCLUDED.committed_at`,
		c.BountyID, c.Reviewer, c.Commitment, c.CommittedAt)
	if err != nil {
		return fmt.Errorf("upsert commitment: %w", err)
	}
	return nil
}

func (p *PostgresStore) DeleteCommitment(ctx context.Context, bountyID int64, reviewer string) error {
	_, err := p.pool.Exec(ctx, `DELETE FROM verdict_commitments WHERE bounty_id = $1 AND reviewer = $2`, bountyID, reviewer)
	if err != nil {
		return fmt.Errorf("delete commitment: %w", err)
	}
	return nil
}

func (p *PostgresStore) GetCommitments(ctx context.Context, bountyID int64) ([]models.VerdictCommitment, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT bounty_id, reviewer, commitment, committed_at
		FROM verdict_commitments WHERE bounty_id = $1 ORDER BY committed_at ASC, reviewer ASC`, bountyID)
	if err != nil {
		return nil, fmt.Errorf("get commitments: %w", err)
	}
	defer rows.Close()

	var out []models.VerdictCommitment
	for rows.Next() {
		var c models.VerdictCommitment
		if err := rows.Scan(&c.BountyID, &c.Reviewer, &c.Commitment, &c.CommittedAt); err != nil {
			return nil, fmt.Errorf("scan commitment: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (p *PostgresStore) UpsertCertificate(ctx context.Context, c models.Certificate) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO certificates (
			cert_id, bounty_id, artifact_hash, target_uri, report_hash, report_uri,
			domain, replicator, outcome, quorum_votes, issued_at, disputed
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (cert_id) DO UPDATE SET
			disputed = EXCLUDED.disputed,
			target_uri = CASE WHEN EXCLUDED.target_uri <> '' THEN EXCLUDED.target_uri ELSE certificates.target_uri END,
			report_hash = CASE WHEN EXCLUDED.report_hash <> '' THEN EXCLUDED.report_hash ELSE certificates.report_hash END,
			report_uri = CASE WHEN EXCLUDED.report_uri <> '' THEN EXCLUDED.report_uri ELSE certificates.report_uri END`,
		c.CertID, c.BountyID, c.ArtifactHash, c.TargetURI, c.ReportHash, c.ReportURI,
		c.Domain, c.Replicator, c.Outcome, c.QuorumVotes, c.IssuedAt, c.Disputed)
	if err != nil {
		return fmt.Errorf("upsert certificate: %w", err)
	}
	return nil
}

func (p *PostgresStore) SetCertificateDisputed(ctx context.Context, certID int64, disputed bool) error {
	tag, err := p.pool.Exec(ctx, `UPDATE certificates SET disputed = $2 WHERE cert_id = $1`, certID, disputed)
	if err != nil {
		return fmt.Errorf("set certificate disputed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PostgresStore) GetCertificate(ctx context.Context, certID int64) (*models.Certificate, error) {
	var c models.Certificate
	err := p.pool.QueryRow(ctx, `
		SELECT cert_id, bounty_id, artifact_hash, target_uri, report_hash, report_uri,
			domain, replicator, outcome, quorum_votes, issued_at, disputed
		FROM certificates WHERE cert_id = $1`, certID).Scan(
		&c.CertID, &c.BountyID, &c.ArtifactHash, &c.TargetURI, &c.ReportHash, &c.ReportURI,
		&c.Domain, &c.Replicator, &c.Outcome, &c.QuorumVotes, &c.IssuedAt, &c.Disputed,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get certificate: %w", err)
	}
	return &c, nil
}

func (p *PostgresStore) ListCertificates(ctx context.Context, filter CertificateFilter) ([]models.Certificate, error) {
	query := `SELECT cert_id, bounty_id, artifact_hash, target_uri, report_hash, report_uri,
		domain, replicator, outcome, quorum_votes, issued_at, disputed FROM certificates`
	var clauses []string
	var args []any
	if filter.ArtifactHash != "" {
		args = append(args, filter.ArtifactHash)
		clauses = append(clauses, fmt.Sprintf("artifact_hash = $%d", len(args)))
	}
	if filter.Domain != "" {
		args = append(args, filter.Domain)
		clauses = append(clauses, fmt.Sprintf("domain = $%d", len(args)))
	}
	if filter.Outcome != "" {
		args = append(args, filter.Outcome)
		clauses = append(clauses, fmt.Sprintf("outcome = $%d", len(args)))
	}
	if filter.Replicator != "" {
		args = append(args, filter.Replicator)
		clauses = append(clauses, fmt.Sprintf("replicator = $%d", len(args)))
	}
	if filter.Disputed != nil {
		args = append(args, *filter.Disputed)
		clauses = append(clauses, fmt.Sprintf("disputed = $%d", len(args)))
	}
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY cert_id DESC"

	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list certificates: %w", err)
	}
	defer rows.Close()

	var out []models.Certificate
	for rows.Next() {
		var c models.Certificate
		if err := rows.Scan(
			&c.CertID, &c.BountyID, &c.ArtifactHash, &c.TargetURI, &c.ReportHash, &c.ReportURI,
			&c.Domain, &c.Replicator, &c.Outcome, &c.QuorumVotes, &c.IssuedAt, &c.Disputed,
		); err != nil {
			return nil, fmt.Errorf("scan certificate: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (p *PostgresStore) UpsertMetadata(ctx context.Context, m models.BountyMetadata) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO bounty_metadata (artifact_hash, doi, repo_url, summary, reproduction_steps)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (artifact_hash) DO UPDATE SET
			doi = EXCLUDED.doi,
			repo_url = EXCLUDED.repo_url,
			summary = EXCLUDED.summary,
			reproduction_steps = EXCLUDED.reproduction_steps`,
		m.ArtifactHash, m.DOI, m.RepoURL, m.Summary, m.ReproductionSteps)
	if err != nil {
		return fmt.Errorf("upsert metadata: %w", err)
	}
	return nil
}

func (p *PostgresStore) GetMetadata(ctx context.Context, artifactHash string) (*models.BountyMetadata, error) {
	var m models.BountyMetadata
	err := p.pool.QueryRow(ctx, `
		SELECT artifact_hash, doi, repo_url, summary, reproduction_steps, created_at
		FROM bounty_metadata WHERE artifact_hash = $1`, artifactHash).Scan(
		&m.ArtifactHash, &m.DOI, &m.RepoURL, &m.Summary, &m.ReproductionSteps, &m.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get metadata: %w", err)
	}
	return &m, nil
}

func (p *PostgresStore) GetStats(ctx context.Context) (models.ProtocolStats, error) {
	var stats models.ProtocolStats
	err := p.pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM bounties),
			(SELECT COUNT(*) FROM bounties WHERE status = 'Open'),
			(SELECT COUNT(*) FROM bounties WHERE status = 'Finalized'),
			(SELECT COUNT(*) FROM certificates),
			(SELECT COUNT(*) FROM reviewers WHERE active = TRUE),
			(SELECT COALESCE(SUM(reward_amount + reviewer_pool + claim_bond_held), 0) FROM bounties WHERE status IN ('Open','Claimed','Submitted')),
			(SELECT COALESCE(SUM(reward_amount + reviewer_pool), 0) FROM bounties WHERE status = 'Finalized'),
			(SELECT last_ledger FROM indexer_state WHERE id = 1),
			(SELECT COUNT(*) FROM certificates WHERE disputed = TRUE),
			(SELECT COUNT(*) FROM certificate_challenges),
			(SELECT COUNT(*) FROM certificate_challenges WHERE status = 'Open'),
			(SELECT COUNT(*) FROM certificate_challenges WHERE status = 'Upheld'),
			(SELECT COUNT(*) FROM certificate_challenges WHERE status = 'Rejected')
	`).Scan(
		&stats.TotalBounties,
		&stats.OpenBounties,
		&stats.FinalizedBounties,
		&stats.TotalCertificates,
		&stats.ActiveReviewers,
		&stats.TotalEscrowed,
		&stats.TotalPaidOut,
		&stats.LastLedger,
		&stats.DisputedCertificates,
		&stats.TotalChallenges,
		&stats.OpenChallenges,
		&stats.UpheldChallenges,
		&stats.RejectedChallenges,
	)
	if err != nil {
		return stats, fmt.Errorf("get stats: %w", err)
	}
	return stats, nil
}

func (p *PostgresStore) ListDomainSummaries(ctx context.Context) ([]models.DomainSummary, error) {
	rows, err := p.pool.Query(ctx, `
		WITH domains AS (
			SELECT domain FROM bounties
			UNION
			SELECT domain FROM certificates
			UNION
			SELECT domain FROM reviewers WHERE active = TRUE
		)
		SELECT
			d.domain,
			COALESCE((SELECT COUNT(*) FROM bounties b WHERE b.domain = d.domain), 0),
			COALESCE((SELECT COUNT(*) FROM bounties b WHERE b.domain = d.domain AND b.status = 'Open'), 0),
			COALESCE((SELECT COUNT(*) FROM bounties b WHERE b.domain = d.domain AND b.status = 'Finalized'), 0),
			COALESCE((SELECT COUNT(*) FROM certificates c WHERE c.domain = d.domain), 0),
			COALESCE((SELECT COUNT(*) FROM reviewers r WHERE r.domain = d.domain AND r.active = TRUE), 0),
			COALESCE((SELECT SUM(reward_amount + reviewer_pool + claim_bond_held) FROM bounties b WHERE b.domain = d.domain AND b.status IN ('Open','Claimed','Submitted')), 0),
			COALESCE((SELECT SUM(reward_amount + reviewer_pool) FROM bounties b WHERE b.domain = d.domain AND b.status = 'Finalized'), 0)
		FROM domains d
		ORDER BY d.domain ASC`)
	if err != nil {
		return nil, fmt.Errorf("list domain summaries: %w", err)
	}
	defer rows.Close()

	var out []models.DomainSummary
	for rows.Next() {
		var s models.DomainSummary
		if err := rows.Scan(
			&s.Domain,
			&s.TotalBounties,
			&s.OpenBounties,
			&s.FinalizedBounties,
			&s.TotalCertificates,
			&s.ActiveReviewers,
			&s.TotalEscrowed,
			&s.TotalPaidOut,
		); err != nil {
			return nil, fmt.Errorf("scan domain summary: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *PostgresStore) UpsertChallenge(ctx context.Context, c models.CertificateChallenge) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO certificate_challenges (
			challenge_id, cert_id, challenger, evidence_hash, evidence_uri, opened_at, status, resolver, resolved_at,
			bond_amount, bond_recipient
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (challenge_id) DO UPDATE SET
			status = EXCLUDED.status,
			resolver = EXCLUDED.resolver,
			resolved_at = EXCLUDED.resolved_at,
			bond_amount = EXCLUDED.bond_amount,
			bond_recipient = EXCLUDED.bond_recipient`,
		c.ChallengeID, c.CertID, c.Challenger, c.EvidenceHash, c.EvidenceURI, c.OpenedAt, c.Status, c.Resolver, c.ResolvedAt,
		c.BondAmount, c.BondRecipient)
	if err != nil {
		return fmt.Errorf("upsert challenge: %w", err)
	}
	return nil
}

func (p *PostgresStore) ResolveChallenge(ctx context.Context, challengeID int64, upheld bool, resolver string, resolvedAt int64) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE certificate_challenges SET status = $2, resolver = $3, resolved_at = $4
		WHERE challenge_id = $1`, challengeID, ChallengeStatusFor(upheld), resolver, resolvedAt)
	if err != nil {
		return fmt.Errorf("resolve challenge: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

const challengeColumns = `challenge_id, cert_id, challenger, evidence_hash, evidence_uri, opened_at, status, resolver, resolved_at, bond_amount, bond_recipient`

func scanChallenge(row pgx.Row) (models.CertificateChallenge, error) {
	var c models.CertificateChallenge
	err := row.Scan(&c.ChallengeID, &c.CertID, &c.Challenger, &c.EvidenceHash, &c.EvidenceURI,
		&c.OpenedAt, &c.Status, &c.Resolver, &c.ResolvedAt, &c.BondAmount, &c.BondRecipient)
	return c, err
}

func (p *PostgresStore) SettleChallengeBond(ctx context.Context, challengeID int64, recipient string) error {
	tag, err := p.pool.Exec(ctx,
		`UPDATE certificate_challenges SET bond_recipient = $2 WHERE challenge_id = $1`, challengeID, recipient)
	if err != nil {
		return fmt.Errorf("settle challenge bond: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PostgresStore) GetChallenge(ctx context.Context, challengeID int64) (*models.CertificateChallenge, error) {
	c, err := scanChallenge(p.pool.QueryRow(ctx,
		`SELECT `+challengeColumns+` FROM certificate_challenges WHERE challenge_id = $1`, challengeID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get challenge: %w", err)
	}
	return &c, nil
}

func (p *PostgresStore) ListChallenges(ctx context.Context, f ChallengeFilter) ([]models.CertificateChallenge, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+challengeColumns+` FROM certificate_challenges
		WHERE ($1 = 0 OR cert_id = $1)
		  AND ($2 = '' OR LOWER(status) = LOWER($2))
		  AND ($3 = '' OR challenger = $3)
		ORDER BY challenge_id DESC`, f.CertID, f.Status, f.Challenger)
	if err != nil {
		return nil, fmt.Errorf("list challenges: %w", err)
	}
	defer rows.Close()
	var out []models.CertificateChallenge
	for rows.Next() {
		c, err := scanChallenge(rows)
		if err != nil {
			return nil, fmt.Errorf("scan challenge: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (p *PostgresStore) RecordActivity(ctx context.Context, a models.ActivityEvent) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO activity_events (
			id, ledger, at, kind, contract, bounty_id, cert_id, challenge_id, actor, domain, amount, detail
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (id) DO NOTHING`,
		a.ID, a.Ledger, a.At, a.Kind, a.Contract, a.BountyID, a.CertID, a.ChallengeID, a.Actor, a.Domain, a.Amount, a.Detail)
	if err != nil {
		return fmt.Errorf("record activity: %w", err)
	}
	return nil
}

func (p *PostgresStore) ListActivity(ctx context.Context, f ActivityFilter) ([]models.ActivityEvent, int, error) {
	const where = `
		WHERE ($1 = 0 OR bounty_id = $1)
		  AND ($2 = 0 OR cert_id = $2)
		  AND ($3 = '' OR actor = $3)
		  AND ($4 = '' OR kind = $4)`
	args := []any{f.BountyID, f.CertID, f.Actor, f.Kind}

	var total int
	if err := p.pool.QueryRow(ctx, `SELECT COUNT(*) FROM activity_events`+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count activity: %w", err)
	}

	limit := any(nil)
	if f.Limit > 0 {
		limit = f.Limit
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, ledger, at, kind, contract, bounty_id, cert_id, challenge_id, actor, domain, amount, detail
		FROM activity_events`+where+`
		ORDER BY ledger DESC, id DESC
		LIMIT $5 OFFSET $6`, append(args, limit, f.Offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("list activity: %w", err)
	}
	defer rows.Close()
	out := []models.ActivityEvent{}
	for rows.Next() {
		var a models.ActivityEvent
		if err := rows.Scan(&a.ID, &a.Ledger, &a.At, &a.Kind, &a.Contract, &a.BountyID, &a.CertID, &a.ChallengeID, &a.Actor, &a.Domain, &a.Amount, &a.Detail); err != nil {
			return nil, 0, fmt.Errorf("scan activity: %w", err)
		}
		out = append(out, a)
	}
	return out, total, rows.Err()
}
