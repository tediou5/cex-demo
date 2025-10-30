# Repository Guidelines

## Project Structure & Module Organization
The entrypoint `src/main.rs` wires together the async runtime, event bus, and service bootstrapping. Shared message types live in `src/types.rs`, while `src/bus.rs` defines the MPMC broadcast layer and deduplicates replica emissions. Service logic is split under `src/services/` (API generator, matching engine, ledger, market data publisher, auditor) with `mod.rs` exposing each service. Runtime configuration is loaded from `config.toml`, and generated artifacts land in `logs/` (per-replica JSONL streams plus audit reports). Build products are kept in Cargo’s `target/` directory; avoid committing either folder.

## Build, Test, and Development Commands
`cargo run --release` executes the full simulation with production-level timing and writes fresh audit logs. Use `cargo run` for quicker development loops when profiling is not needed. `cargo test` should accompany new logic; add integration fixtures under `tests/` when validating cross-service flows. `cargo fmt` and `cargo clippy --all-targets -- -D warnings` must pass before sending a PR.

## Coding Style & Naming Conventions
Follow Rust 2021 defaults with 4-space indentation and `rustfmt` as the source of truth. Modules and files use `snake_case`, types and enums use `PascalCase`, and constants stay in `SCREAMING_SNAKE_CASE`. Keep service boundaries explicit: prefer constructor functions that accept structs instead of passing loose tuples. Leverage `anyhow::Context` for fallible operations and `tracing::{info, warn, instrument}` macros for observability.

## Testing Guidelines
Unit tests for matching logic or ledger math belong alongside their modules in `src/services/`. Broader consistency checks should live in `tests/` and spin up the orchestrated pipeline. Mirror the naming style `mod_name::tests` or `tests/feature_name.rs` for discoverability. Maintain deterministic seeds via `config.toml` or explicit RNGs so snapshot comparisons remain stable. Aim for coverage on settlement invariants and audit failure paths before extending order types.

## High Availability & Deduplication
`config.toml` controls active-active redundancy through `[service_replicas]`. Each replica receives identical inputs; the event bus collapses duplicates by tracking `(source role, event variant, seq)` and only forwarding monotonic seq increments. Replica log files (`logs/matching.replicaXX.jsonl`, etc.) must remain byte-identical—auditor checks will fail if any diverge. When validating changes, run at least one `cargo run --release` to inspect `logs/audit.txt` for the `Replica Consistency` result.

## Commit & Pull Request Guidelines
Recent commits follow short, imperative subjects (for example, `Align audit snapshot expectations`). Keep bodies focused on the “what” and “why”; link GitHub issues with `Fixes #123` when applicable. PRs must summarize the scenario, list impacted services, and document any config or log schema changes. Include reproduction commands (e.g., `cargo run --release`) and attach relevant excerpts from `logs/audit.txt` if behavior changes. Request review from a maintainer familiar with the touched subsystem when altering matching, ledger, or auditor code.

## Configuration & Operational Notes
Document any `config.toml` adjustments inside the PR to keep test environments reproducible. `[service_replicas]` defaults to three per service; scaling down for tests is acceptable but call it out. Do not commit artifacts under `logs/`; provide sanitized snippets instead, and ensure stale replica logs are deleted before shipping changes.
