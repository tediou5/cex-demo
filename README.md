# CEX Demo - Cryptocurrency Exchange Simulation

A minimal viable cryptocurrency exchange (CEX) implementation in Rust, demonstrating the core components of a trading system: API ordering, matching engine, ledger, market data, and comprehensive auditing.

## Overview

This project implements a **single-process, multi-threaded** CEX simulation that models the complete flow from order submission to settlement and market data publication. It serves as an educational and verification tool for understanding exchange architecture and ensuring system consistency.

### Key Features

- **Market Price Matching**: Supports market orders (takers) that execute against resting liquidity
- **Order Book Management**: Price-time priority matching with maker liquidity provision
- **Real-time Settlement**: Dual-asset (BTC/USDT) balance management with immediate settlement
- **Market Data Publishing**: L2 snapshots every 100 orders + trade feed
- **Comprehensive Auditing**: Six-point verification system ensuring system integrity
- **Deterministic Execution**: Reproducible results using fixed RNG seeds

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   API Service   │    │ Matching Engine  │    │ Ledger Service  │
│   (Data Gen)    │───▶│  (Single Thread) │───▶│   (Settlement)  │
└─────────────────┘    └──────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Event Bus (MPMC Broadcast)                   │
└─────────────────────────────────────────────────────────────────┘
         │                       │
         ▼                       ▼
┌─────────────────┐    ┌─────────────────┐
│ Market Data     │    │    Auditor      │
│   Service       │    │  (Offline)      │
└─────────────────┘    └─────────────────┘
```

### Components

- **API Service**: Generates deterministic test data (500 liquidity + 10000 market orders)
- **Matching Engine**: Single-threaded order book with price-time priority
- **Ledger Service**: Processes trades and maintains account balances
- **Market Data Service**: Publishes L2 snapshots and trade feed
- **Auditor**: Post-execution verification of system consistency

## Quick Start

### Prerequisites

- Rust 1.78+ with Cargo
- No external dependencies required

### Build and Run

```bash
# Clone and navigate to project
cd cex-demo

# Run with optimizations (recommended)
cargo run --release

# Development build
cargo run
```

### Expected Output

```
✅ CEX Demo completed successfully - ALL AUDIT CHECKS PASSED
📊 Audit summary:
  Replica Consistency: ✅ PASS
  Trade Reconciliation: ✅ PASS
  Asset Conservation: ✅ PASS
  Book Consistency: ✅ PASS
  Sequence Integrity: ✅ PASS
  Balance Validation: ✅ PASS
  Reproducibility: ✅ PASS
  Total Trades: ~800
  Total Balance Updates: ~3200
  Total Book Snapshots: 101
```

## Configuration

Edit `config.toml` to customize system parameters:

```toml
[symbol]
name = "BTCUSDT"
tick_size = 100        # 0.01 USDT minimum price increment
lot_size = 1000        # 0.0001 BTC minimum quantity
init_mid = 6000000     # 60,000.00 USDT initial mid price
levels_each_side = 50  # Order book depth

[test]
total_orders = 10000   # Number of market orders to generate
taker_accounts = 5     # Number of taker accounts
maker_accounts = 5     # Number of maker accounts
seed = 20251029        # RNG seed for reproducibility

[accounts.initial_balance]
maker_btc = 1000000000000    # 10,000.0000 BTC per maker
maker_usdt = 10000000000000  # 100,000,000.00 USDT per maker
taker_btc = 100000000000     # 1,000.0000 BTC per taker
taker_usdt = 1000000000000   # 10,000,000.00 USDT per taker

[service_replicas]
matching = 3        # Matching engines in active-active mode
ledger = 3          # Ledger processors (idempotent, seq deduped)
market_data = 3     # Market data relays generating identical snapshots
```

## Generated Logs

The system produces structured JSON logs for analysis:

- **`api.jsonl`**: All commands sent by the API service
- **`matching.replicaXX.jsonl`**: Matching engine events (trades, book updates, etc.)
- **`ledger.replicaXX.jsonl`**: Balance and position updates
- **`market_data.replicaXX.jsonl`**: L2 snapshots and trade feed
- **`audit.txt`**: Human-readable audit report
- **`audit.json`**: Machine-readable audit results

Replica streams are deduplicated on `(role, event type, seq)` before they hit the bus; identical files confirm healthy redundancy. Audit checks fail if any replica diverges.

## Testing and Validation

```bash
# Run with default 10,000 orders
cargo run --release

# Format code
cargo fmt

# Check for issues
cargo clippy --all-targets

# Run tests (if any)
cargo test
```

## Limitations and Future Improvements

### Current Limitations
- Single symbol support (BTCUSDT only)
- No limit orders for takers
- No order cancellation
- No fee calculation
- No multi-level maker rebates
