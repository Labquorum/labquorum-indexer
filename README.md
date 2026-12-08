<p align="center">
  <img src=".github/assets/banner.svg" alt="LabQuorum" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/Labquorum/labquorum-indexer/actions/workflows/ci.yml">
    <img src="https://github.com/Labquorum/labquorum-indexer/actions/workflows/ci.yml/badge.svg" alt="CI" />
  </a>
  <img src="https://img.shields.io/badge/go-1.25-00ADD8" alt="Go 1.25" />
  <img src="https://img.shields.io/badge/postgres-pgx%2Fv5-336791" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/license-Apache--2.0-green" alt="Apache 2.0" />
</p>

# LabQuorum — Indexer & API | [Live App](https://labquorum.vercel.app) | [Documentation](https://labquorum.github.io/labquorum-web/)

Go Soroban RPC event indexer, PostgreSQL persistence layer, and REST API for the **LabQuorum** open-science replication protocol on Stellar.

It polls `getEvents` from Soroban RPC for `bounty_escrow`, `reviewer_registry`, and `replication_registry`, decodes `#[contractevent]` XDR payloads, persists bounty lifecycles and certificates into PostgreSQL (with an in-memory fallback for local tests), and serves fast query endpoints plus off-chain DOI/rubric metadata.

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Service status, last indexed ledger, contract IDs |
| `GET` | `/metrics` | Prometheus metrics for sync lag, errors, and escrow totals |
| `GET` | `/openapi.yaml` | OpenAPI 3.1 specification |
| `GET` | `/docs` | Interactive Scalar OpenAPI documentation explorer |
| `GET` | `/api/v1/stats` | Protocol totals (bounties, certificates, escrowed USDC, reviewers, disputed certificates, challenges by status) |
| `GET` | `/api/v1/activity` | Protocol event timeline, newest first (`bounty_id`, `cert_id`, `actor`, `kind`, `limit`, `offset`) |
| `GET` | `/api/v1/activity/feed.xml` | Atom feed of the activity timeline (same filters) for feed readers and alerts |
| `GET` | `/api/v1/domains` | Per-domain breakdown of bounties, certificates, reviewers, and escrow |
| `GET` | `/api/v1/bounties` | List bounties (`status`, `domain`, `sponsor`, `claimant`, `limit`, `offset`) |
| `GET` | `/api/v1/bounties/search` | Search bounties by title, artifact hash, domain, DOI, or summary |
| `GET` | `/api/v1/bounties/export.csv` | Export filtered bounty ledger as RFC-4180 CSV |
| `GET` | `/api/v1/bounties/{id}` | Full bounty state, votes, pending commitments, certificate, metadata |
| `POST` | `/api/v1/bounties/metadata` | Attach DOI, repository URL, and reproduction summary |
| `GET` | `/api/v1/certificates` | List minted replication certificates (`artifact_hash`, `domain`, `outcome`, `replicator`, `disputed`, `limit`, `offset`) |
| `GET` | `/api/v1/certificates/export.csv` | Export filtered replication certificates as RFC-4180 CSV |
| `GET` | `/api/v1/certificates/feed.json` | JSON Feed 1.1 of latest 50 replication certificates |
| `GET` | `/api/v1/certificates/feed.xml` | Atom 1.0 XML feed of latest 50 replication certificates |
| `GET` | `/api/v1/certificates/{id}` | Get single replication certificate by ID |
| `GET` | `/api/v1/certificates/by-artifact/{hash}` | Look up certificates by 64-char artifact SHA-256 |
| `GET` | `/api/v1/replicators/leaderboard` | Rank replicators by undisputed certificates and USDC earned (`domain`) |
| `GET` | `/api/v1/replicators/{address}` | Replicator portfolio: outcomes, disputes, earnings, certificates |
| `GET` | `/api/v1/challenges` | List public certificate challenges (`status`, `cert_id`, `challenger` filters) |
| `GET` | `/api/v1/challenges/{id}` | Fetch one challenge with evidence and resolution |
| `GET` | `/api/v1/reviewers` | List accredited domain reviewers |
| `GET` | `/api/v1/reviewers/leaderboard` | Active reviewers ranked by quorum agreements and rate |
| `GET` | `/api/v1/reviewers/{address}` | Get reviewer profile by Stellar address |
| `GET` | `/api/v1/reviewers/{address}/stats` | Reviewer agreement rate and recent verdict projections |
| `GET` | `/api/v1/stewards` | List active delegated institutional domain stewards |
| `POST` | `/api/v1/verify-artifact` | Compute SHA-256 and check matching replication certificates |

## Deploy

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/Labquorum/labquorum-indexer)

The button reads [`render.yaml`](render.yaml): a free PostgreSQL database plus the indexer (Docker), pre-configured for the live Testnet contracts. `PUBLIC_APP_URL` defaults to the live web app (https://labquorum.vercel.app) so feed entries link to its pages. The web app expects the indexer at `https://labquorum-indexer.onrender.com`; if Render assigns a different URL, update `NEXT_PUBLIC_INDEXER_URL` in the Vercel project.

## Quick Start

```bash
cp .env.example .env
go test -race -v ./...
go run ./cmd/server
```

Run PostgreSQL store integration tests against a local or ephemeral Postgres instance:

```bash
TEST_DATABASE_URL="postgres://labquorum:labquorum@localhost:5432/labquorum?sslmode=disable" \
  go test -tags=integration -race -v ./internal/store/...
```

## How Syncing Works

Every `POLL_INTERVAL_SECONDS` the indexer asks Soroban RPC for contract events after its last checkpoint and follows the `getEvents` cursor until it reaches the latest ledger. Stellar RPC scans a bounded number of ledgers per request (10,000 on Testnet), so catching up can take several requests. Checkpoints only land on fully processed ledgers, so an RPC failure mid-sync never applies an event twice or skips one.

- `START_LEDGER` sets where a fresh database begins. `0` means roughly the last 5,000 ledgers.
- RPC only keeps about 7 days of events (`getHealth` → `oldestLedger`). If `START_LEDGER` is older, the indexer logs a warning and starts from the oldest retained ledger.
- At startup the indexer also reads bounties, votes, certificates and challenges directly from contract state, so these stay complete even when their events have aged out. The activity timeline, reviewer records and settled bond payouts come only from events; backfilling those past retention needs an archival RPC.
- Large backlogs are worked through 5,000 events per poll, so the API stays responsive while catching up.

## Related Repositories

- [`labquorum-contracts`](https://github.com/Labquorum/labquorum-contracts) — Rust / Soroban smart contracts
- [`labquorum-web`](https://github.com/Labquorum/labquorum-web) — TypeScript SDK (`@labquorum/sdk`), Next.js app, and documentation

## Maintainers

| Maintainer | GitHub | Role |
|---|---|---|
| Maintainer | [@smog123](https://github.com/smog123) | Go Indexer & API |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

<a href="https://github.com/Labquorum/labquorum-indexer/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=Labquorum/labquorum-indexer" alt="Contributors" />
</a>
