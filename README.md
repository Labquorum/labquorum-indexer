<p align="center">
  <a href="https://github.com/Labquorum/labquorum-indexer/actions/workflows/ci.yml">
    <img src="https://github.com/Labquorum/labquorum-indexer/actions/workflows/ci.yml/badge.svg" alt="CI" />
  </a>
  <img src="https://img.shields.io/badge/go-1.25-00ADD8" alt="Go 1.25" />
  <img src="https://img.shields.io/badge/postgres-pgx%2Fv5-336791" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/license-Apache--2.0-green" alt="Apache 2.0" />
</p>

# LabQuorum — Indexer & API | [Documentation](https://labquorum.github.io/labquorum-web/)

Go Soroban RPC event indexer, PostgreSQL persistence layer, and REST API for the **LabQuorum** open-science replication protocol on Stellar.

It polls `getEvents` from Soroban RPC for `bounty_escrow`, `reviewer_registry`, and `replication_registry`, decodes `#[contractevent]` XDR payloads, persists bounty lifecycles and certificates into PostgreSQL (with an in-memory fallback for local tests), and serves fast query endpoints plus off-chain DOI/rubric metadata.

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Service status, last indexed ledger, contract IDs |
| `GET` | `/api/v1/stats` | Protocol totals (bounties, certificates, escrowed USDC, reviewers) |
| `GET` | `/api/v1/bounties` | List bounties (`status`, `domain`, `sponsor`, `claimant`, `limit`, `offset`) |
| `GET` | `/api/v1/bounties/{id}` | Full bounty state, reviewer votes, certificate, rubric metadata |
| `POST` | `/api/v1/bounties/metadata` | Attach DOI, repository URL, and reproduction summary |
| `GET` | `/api/v1/certificates` | List minted replication certificates (`limit`, `offset`) |
| `GET` | `/api/v1/certificates/feed.json` | JSON Feed 1.1 of latest 50 replication certificates |
| `GET` | `/api/v1/certificates/by-artifact/{hash}` | Look up certificates by 64-char artifact SHA-256 |
| `GET` | `/api/v1/reviewers` | List accredited domain reviewers |
| `POST` | `/api/v1/verify-artifact` | Compute SHA-256 and check matching replication certificates |

## Quick Start

```bash
cp .env.example .env
go test -race -v ./...
go run ./cmd/server
```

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
