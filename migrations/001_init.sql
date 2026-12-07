CREATE TABLE IF NOT EXISTS indexer_state (
    id SMALLINT PRIMARY KEY DEFAULT 1,
    last_ledger BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO indexer_state (id, last_ledger) VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS reviewers (
    address TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    affiliation_hash TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    verdicts_submitted BIGINT NOT NULL DEFAULT 0,
    quorum_agreements BIGINT NOT NULL DEFAULT 0,
    registered_at BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bounties (
    id BIGINT PRIMARY KEY,
    sponsor TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    artifact_hash TEXT NOT NULL,
    rubric_uri TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL,
    reward_amount BIGINT NOT NULL,
    reviewer_pool BIGINT NOT NULL,
    required_quorum INTEGER NOT NULL,
    claim_deadline BIGINT NOT NULL,
    status TEXT NOT NULL,
    claimant TEXT,
    claim_bond_held BIGINT NOT NULL DEFAULT 0,
    claim_expires_at BIGINT NOT NULL DEFAULT 0,
    report_hash TEXT,
    report_uri TEXT,
    review_expires_at BIGINT NOT NULL DEFAULT 0,
    reproduced_votes INTEGER NOT NULL DEFAULT 0,
    failed_votes INTEGER NOT NULL DEFAULT 0,
    inconclusive_votes INTEGER NOT NULL DEFAULT 0,
    final_outcome TEXT,
    certificate_id BIGINT,
    created_at BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bounties_status ON bounties (status);
CREATE INDEX IF NOT EXISTS idx_bounties_domain ON bounties (domain);
CREATE INDEX IF NOT EXISTS idx_bounties_artifact ON bounties (artifact_hash);

CREATE TABLE IF NOT EXISTS verdict_votes (
    bounty_id BIGINT NOT NULL REFERENCES bounties(id) ON DELETE CASCADE,
    reviewer TEXT NOT NULL,
    verdict TEXT NOT NULL,
    notes_hash TEXT NOT NULL,
    cast_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (bounty_id, reviewer)
);

CREATE TABLE IF NOT EXISTS verdict_commitments (
    bounty_id BIGINT NOT NULL REFERENCES bounties(id) ON DELETE CASCADE,
    reviewer TEXT NOT NULL,
    commitment TEXT NOT NULL,
    committed_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (bounty_id, reviewer)
);

CREATE TABLE IF NOT EXISTS certificates (
    cert_id BIGINT PRIMARY KEY,
    bounty_id BIGINT NOT NULL,
    artifact_hash TEXT NOT NULL,
    target_uri TEXT NOT NULL DEFAULT '',
    report_hash TEXT NOT NULL DEFAULT '',
    report_uri TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL,
    replicator TEXT NOT NULL,
    outcome TEXT NOT NULL,
    quorum_votes INTEGER NOT NULL,
    issued_at BIGINT NOT NULL DEFAULT 0,
    disputed BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_certificates_artifact ON certificates (artifact_hash);

CREATE TABLE IF NOT EXISTS bounty_metadata (
    artifact_hash TEXT PRIMARY KEY,
    doi TEXT NOT NULL DEFAULT '',
    repo_url TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    reproduction_steps TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bounty_metadata_doi ON bounty_metadata (doi);

CREATE TABLE IF NOT EXISTS domain_stewards (
    domain TEXT PRIMARY KEY,
    steward TEXT NOT NULL,
    updated_at BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS certificate_challenges (
    challenge_id BIGINT PRIMARY KEY,
    cert_id BIGINT NOT NULL,
    challenger TEXT NOT NULL,
    evidence_hash TEXT NOT NULL,
    evidence_uri TEXT NOT NULL,
    opened_at BIGINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'Open',
    resolver TEXT,
    resolved_at BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_certificate_challenges_cert ON certificate_challenges (cert_id);
CREATE INDEX IF NOT EXISTS idx_certificate_challenges_status ON certificate_challenges (status);

CREATE TABLE IF NOT EXISTS activity_events (
    id TEXT PRIMARY KEY,
    ledger BIGINT NOT NULL DEFAULT 0,
    at BIGINT NOT NULL DEFAULT 0,
    kind TEXT NOT NULL,
    contract TEXT NOT NULL DEFAULT '',
    bounty_id BIGINT,
    cert_id BIGINT,
    challenge_id BIGINT,
    actor TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL DEFAULT '',
    amount BIGINT NOT NULL DEFAULT 0,
    detail TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_activity_events_ledger ON activity_events (ledger DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_activity_events_bounty ON activity_events (bounty_id);
CREATE INDEX IF NOT EXISTS idx_activity_events_cert ON activity_events (cert_id);
CREATE INDEX IF NOT EXISTS idx_activity_events_actor ON activity_events (actor);

-- v0.7.0 challenge bonds
ALTER TABLE certificate_challenges ADD COLUMN IF NOT EXISTS bond_amount BIGINT NOT NULL DEFAULT 0;
ALTER TABLE certificate_challenges ADD COLUMN IF NOT EXISTS bond_recipient TEXT;
