# Contributing to LabQuorum

Thank you for contributing to **LabQuorum**. All three repositories participate in the **Stellar Wave Program** on Drips.

## Finding Issues

- Browse open issues labeled `good first issue`, `bug`, or `enhancement`.
- If you are contributing through Drips Wave, apply for the issue on the Wave dashboard and wait for assignment before opening a pull request.

## Pull Request Process

1. Fork the repository and create a branch from `main` (`feat/...` or `fix/...`).
2. Follow conventional commits (`feat(scope): description`, `fix(scope): description`).
3. Ensure all CI checks pass locally before submitting:
   - **Contracts (`labquorum-contracts`)**: `cargo test && stellar contract build`
   - **Indexer (`labquorum-indexer`)**: `go test -race ./... && go build ./cmd/server`
   - **Web & SDK (`labquorum-web`)**: `pnpm --filter @labquorum/sdk test && pnpm --filter @labquorum/web typecheck && pnpm --filter @labquorum/web build`
4. Reference the target issue in your PR description (`Closes #<number>`).
