# Security Policy

## Audit Status

LabQuorum smart contracts, indexer, and web application are currently **unaudited** and deployed on **Stellar Testnet** for testing and Stellar Wave evaluation. Do not deposit mainnet funds until a formal third-party security audit is completed.

## Scope

- `labquorum-contracts`: Soroban smart contracts (`reviewer_registry`, `replication_registry`, `bounty_escrow`, `test_faucet`)
- `labquorum-indexer`: Go Soroban RPC event indexer and REST API
- `labquorum-web`: `@labquorum/sdk` and Next.js application

## Reporting a Vulnerability

Please report suspected security issues privately rather than opening a public GitHub issue:

- GitHub Security Advisories: open a private advisory under the repository's **Security** tab
- Maintainer: `@smog123`

We acknowledge reports within 48 hours and coordinate disclosure before publishing fixes.
