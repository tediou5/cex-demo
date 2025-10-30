use crate::config::Config;
use crate::types::AuditResult;
use crate::types::*;
use anyhow::Result;
use serde_json;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use tracing::{debug, info, warn};

pub struct Auditor {
    config: Config,
}

#[derive(Debug, Default)]
struct BookState {
    bids: BTreeMap<Price, Qty>,
    asks: BTreeMap<Price, Qty>,
}

#[derive(Debug, Clone)]
struct TradeDetails {
    taker_usdt_delta: i128,
    taker_btc_delta: i128,
    maker_usdt_delta: i128,
    maker_btc_delta: i128,
}

#[derive(Debug)]
struct AccountBalances {
    btc: i128,
    usdt: i128,
}

#[derive(Debug)]
struct AuditError {
    error_type: String,
    details: String,
    expected: String,
    actual: String,
}

impl AuditError {
    fn new(error_type: &str, details: &str, expected: &str, actual: &str) -> Self {
        Self {
            error_type: error_type.to_string(),
            details: details.to_string(),
            expected: expected.to_string(),
            actual: actual.to_string(),
        }
    }
}

impl Auditor {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    pub async fn run_audit(&self) -> Result<AuditResult> {
        info!("Starting comprehensive audit with detailed verification");

        // Read all log files across replicas
        let matching_logs = self.read_replica_logs("matching")?;
        let ledger_logs = self.read_replica_logs("ledger")?;
        let market_data_logs = self.read_replica_logs("market_data")?;

        info!(
            "Loaded replica counts: matching={}, ledger={}, market_data={}",
            matching_logs.len(),
            ledger_logs.len(),
            market_data_logs.len()
        );

        let mut audit_errors = Vec::new();

        let matching_replica_consistent =
            self.verify_replica_consistency("MatchingEngine", &matching_logs, &mut audit_errors);
        let ledger_replica_consistent =
            self.verify_replica_consistency("LedgerService", &ledger_logs, &mut audit_errors);
        let market_replica_consistent = self.verify_replica_consistency(
            "MarketDataService",
            &market_data_logs,
            &mut audit_errors,
        );

        let replica_consistency_passed =
            matching_replica_consistent && ledger_replica_consistent && market_replica_consistent;

        let matching_events = matching_logs[0].1.clone();
        let ledger_events = ledger_logs[0].1.clone();
        let market_data_events = market_data_logs[0].1.clone();

        info!(
            "Loaded events from primary replicas: matching={}, ledger={}, market_data={}",
            matching_events.len(),
            ledger_events.len(),
            market_data_events.len()
        );

        // Perform detailed verification checks
        let trade_reconciliation_passed = self
            .verify_trade_reconciliation(&matching_events, &ledger_events, &mut audit_errors)
            .await?;

        let asset_conservation_passed = self
            .verify_asset_conservation(&ledger_events, &mut audit_errors)
            .await?;

        let book_consistency_passed = self
            .verify_book_consistency(&matching_events, &market_data_events, &mut audit_errors)
            .await?;

        let sequence_integrity_passed = self
            .verify_sequence_integrity(
                &matching_events,
                &ledger_events,
                &market_data_events,
                &mut audit_errors,
            )
            .await?;

        let balance_validation_passed = self
            .verify_balance_calculations(&matching_events, &ledger_events, &mut audit_errors)
            .await?;

        let reproducibility_passed = self
            .verify_reproducibility(&matching_events, &market_data_events, &mut audit_errors)
            .await?;

        // Count statistics
        let total_trades = matching_events
            .iter()
            .filter(|e| matches!(e.event, Event::Trade(_)))
            .count();

        let total_balance_updates = ledger_events
            .iter()
            .filter(|e| matches!(e.event, Event::BalanceUpdated(_)))
            .count();

        let total_book_snapshots = market_data_events
            .iter()
            .filter(|e| matches!(e.event, Event::MdL2Snapshot(_)))
            .count();

        let audit_result = AuditResult {
            replica_consistency_passed,
            trade_reconciliation_passed,
            asset_conservation_passed,
            book_consistency_passed,
            sequence_integrity_passed,
            balance_validation_passed,
            reproducibility_passed,
            total_trades,
            total_balance_updates,
            total_book_snapshots,
        };

        // Write detailed audit reports
        self.write_detailed_audit_reports(&audit_result, &audit_errors)
            .await?;

        info!(
            "Audit completed: {} (found {} issues)",
            if audit_result.all_passed() {
                "ALL PASSED"
            } else {
                "SOME FAILED"
            },
            audit_errors.len()
        );

        Ok(audit_result)
    }

    fn read_replica_logs(&self, prefix: &str) -> Result<Vec<(String, Vec<EventEnvelope>)>> {
        let logs_dir = Path::new("logs");
        let mut replica_paths: Vec<(String, PathBuf)> = Vec::new();
        let mut legacy_paths: Vec<(String, PathBuf)> = Vec::new();

        for entry in fs::read_dir(logs_dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }

            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };

            if file_name.starts_with(prefix) && file_name.ends_with(".jsonl") {
                if file_name.contains(".replica") {
                    replica_paths.push((file_name.to_string(), path));
                } else {
                    legacy_paths.push((file_name.to_string(), path));
                }
            }
        }

        let mut paths = if !replica_paths.is_empty() {
            replica_paths
        } else {
            legacy_paths
        };

        if paths.is_empty() {
            anyhow::bail!("No log files found for prefix '{}'", prefix);
        }

        paths.sort_by(|a, b| a.0.cmp(&b.0));

        let mut logs = Vec::with_capacity(paths.len());
        for (name, path) in paths {
            let events = self.read_jsonl_file(&path)?;
            logs.push((name, events));
        }

        Ok(logs)
    }

    fn read_jsonl_file<P: AsRef<Path>>(&self, path: P) -> Result<Vec<EventEnvelope>> {
        let path_ref = path.as_ref();
        let file = File::open(path_ref)?;
        let reader = BufReader::new(file);
        let mut events = Vec::new();

        for (line_no, line) in reader.lines().enumerate() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }

            match serde_json::from_str::<EventEnvelope>(&line) {
                Ok(envelope) => events.push(envelope),
                Err(e) => {
                    warn!(
                        "Failed to parse line {} in {}: {}",
                        line_no + 1,
                        path_ref.display(),
                        e
                    );
                }
            }
        }

        Ok(events)
    }

    fn verify_replica_consistency(
        &self,
        service_label: &str,
        logs: &[(String, Vec<EventEnvelope>)],
        errors: &mut Vec<AuditError>,
    ) -> bool {
        if logs.len() <= 1 {
            info!(
                "{} replica consistency: PASS ({} replica)",
                service_label,
                logs.len()
            );
            return true;
        }

        let (primary_name, primary_events) = &logs[0];
        let mut consistent = true;

        for (name, events) in logs.iter().skip(1) {
            if events != primary_events {
                consistent = false;
                let detail = format!(
                    "{} replica {} diverged from {}",
                    service_label, name, primary_name
                );
                let actual = if events.len() != primary_events.len() {
                    format!(
                        "Expected {} events, got {}",
                        primary_events.len(),
                        events.len()
                    )
                } else {
                    "Event payload mismatch across replicas".to_string()
                };
                errors.push(AuditError::new(
                    "Replica Consistency",
                    &detail,
                    "Identical event stream across replicas",
                    &actual,
                ));
            }
        }

        info!(
            "{} replica consistency: {} ({} replicas)",
            service_label,
            if consistent { "PASS" } else { "FAIL" },
            logs.len()
        );

        consistent
    }

    async fn verify_trade_reconciliation(
        &self,
        matching_events: &[EventEnvelope],
        ledger_events: &[EventEnvelope],
        errors: &mut Vec<AuditError>,
    ) -> Result<bool> {
        info!("Verifying detailed trade reconciliation");

        // Extract all trades from matching engine
        let mut trades = HashMap::new();
        for envelope in matching_events {
            if let Event::Trade(trade) = &envelope.event {
                trades.insert(trade.trade_id.clone(), trade.clone());
            }
        }

        // Extract balance updates and sort by sequence number for precise matching
        let mut balance_updates: Vec<_> = ledger_events
            .iter()
            .filter_map(|e| {
                if let Event::BalanceUpdated(balance) = &e.event {
                    Some(balance.clone())
                } else {
                    None
                }
            })
            .collect();

        // Sort by ledger sequence number for precise trade matching
        balance_updates.sort_by_key(|b| b.seq_led.value());

        // Create a mapping of trades by sequence for efficient lookup
        let mut trades_by_seq: Vec<_> = trades.iter().collect();
        trades_by_seq.sort_by_key(|(_, trade)| trade.seq_me.value());

        let mut failed_trades = 0;
        let mut balance_idx = 0;

        // Process each trade in sequence order to match with balance updates
        for (trade_id, trade) in trades_by_seq {
            // Calculate expected balance changes
            let expected_changes = self.calculate_expected_trade_balance_changes(trade);

            // Find exactly the 4 balance updates for this specific trade
            let mut trade_balance_updates = Vec::new();

            // Look for balance updates with exact timestamp and participant match
            for update in &balance_updates[balance_idx..] {
                // Only consider updates with exact timestamp match
                if update.ts != trade.ts {
                    continue;
                }

                // Only consider updates for this trade's participants
                if update.account_id == trade.taker_account_id
                    || update.account_id == trade.maker_account_id
                {
                    trade_balance_updates.push(update.clone());
                }

                // Stop once we have the expected 4 balance updates for this trade
                if trade_balance_updates.len() >= 4 {
                    break;
                }
            }

            // We expect exactly 4 balance updates per trade (2 per participant)
            if trade_balance_updates.len() != 4 {
                errors.push(AuditError::new(
                    "Trade Reconciliation",
                    &format!("Trade {} has incorrect number of balance updates", trade_id),
                    "4 balance updates (2 per participant)",
                    &format!("{} balance updates found", trade_balance_updates.len()),
                ));
                failed_trades += 1;
                continue;
            }

            // Aggregate the actual balance changes
            let mut taker_btc_change = 0i128;
            let mut taker_usdt_change = 0i128;
            let mut maker_btc_change = 0i128;
            let mut maker_usdt_change = 0i128;

            for update in &trade_balance_updates {
                match (update.account_id.as_str(), update.asset.as_str()) {
                    (acc, "BTC") if acc == trade.taker_account_id => {
                        taker_btc_change = update.delta; // Should be exactly one update per account/asset
                    }
                    (acc, "USDT") if acc == trade.taker_account_id => {
                        taker_usdt_change = update.delta;
                    }
                    (acc, "BTC") if acc == trade.maker_account_id => {
                        maker_btc_change = update.delta;
                    }
                    (acc, "USDT") if acc == trade.maker_account_id => {
                        maker_usdt_change = update.delta;
                    }
                    _ => {}
                }
            }

            // Verify each balance change matches expected values exactly
            let mut trade_errors = Vec::new();

            if taker_btc_change != expected_changes.taker_btc_delta {
                trade_errors.push(format!(
                    "Taker BTC: expected {}, got {}",
                    expected_changes.taker_btc_delta, taker_btc_change
                ));
            }

            if taker_usdt_change != expected_changes.taker_usdt_delta {
                trade_errors.push(format!(
                    "Taker USDT: expected {}, got {}",
                    expected_changes.taker_usdt_delta, taker_usdt_change
                ));
            }

            if maker_btc_change != expected_changes.maker_btc_delta {
                trade_errors.push(format!(
                    "Maker BTC: expected {}, got {}",
                    expected_changes.maker_btc_delta, maker_btc_change
                ));
            }

            if maker_usdt_change != expected_changes.maker_usdt_delta {
                trade_errors.push(format!(
                    "Maker USDT: expected {}, got {}",
                    expected_changes.maker_usdt_delta, maker_usdt_change
                ));
            }

            if !trade_errors.is_empty() {
                failed_trades += 1;
                errors.push(AuditError::new(
                    "Trade Reconciliation",
                    &format!("Trade {} balance verification failed", trade_id),
                    &format!(
                        "Exact balance changes for {} {} @ {} qty {}",
                        trade.side as u8, trade.symbol, trade.price, trade.qty
                    ),
                    &trade_errors.join("; "),
                ));
            }

            // Advance the balance index to avoid reprocessing
            balance_idx += 4;
        }

        let passed = failed_trades == 0;
        info!(
            "Trade reconciliation: {} ({} trades verified, {} failed)",
            if passed { "PASS" } else { "FAIL" },
            trades.len(),
            failed_trades
        );

        Ok(passed)
    }

    fn calculate_expected_trade_balance_changes(&self, trade: &Trade) -> TradeDetails {
        let cost = trade.price as i128 * trade.qty as i128;

        match trade.side {
            Side::Buy => TradeDetails {
                taker_usdt_delta: -cost,               // Taker pays USDT
                taker_btc_delta: trade.qty as i128,    // Taker gets BTC
                maker_usdt_delta: cost,                // Maker gets USDT
                maker_btc_delta: -(trade.qty as i128), // Maker gives BTC
            },
            Side::Sell => TradeDetails {
                taker_usdt_delta: cost,                // Taker gets USDT
                taker_btc_delta: -(trade.qty as i128), // Taker gives BTC
                maker_usdt_delta: -cost,               // Maker pays USDT
                maker_btc_delta: trade.qty as i128,    // Maker gets BTC
            },
        }
    }

    async fn verify_asset_conservation(
        &self,
        ledger_events: &[EventEnvelope],
        errors: &mut Vec<AuditError>,
    ) -> Result<bool> {
        info!("Verifying detailed asset conservation");

        let mut total_btc_delta = 0i128;
        let mut total_usdt_delta = 0i128;
        let mut account_deltas: HashMap<String, (i128, i128)> = HashMap::new();

        for envelope in ledger_events {
            if let Event::BalanceUpdated(balance) = &envelope.event {
                let (btc_delta, usdt_delta) = account_deltas
                    .entry(balance.account_id.clone())
                    .or_insert((0, 0));

                match balance.asset.as_str() {
                    "BTC" => {
                        *btc_delta += balance.delta;
                        total_btc_delta += balance.delta;
                    }
                    "USDT" => {
                        *usdt_delta += balance.delta;
                        total_usdt_delta += balance.delta;
                    }
                    _ => {
                        errors.push(AuditError::new(
                            "Asset Conservation",
                            &format!("Unknown asset: {}", balance.asset),
                            "BTC or USDT",
                            &balance.asset,
                        ));
                    }
                }
            }
        }

        let mut conservation_passed = true;

        // Verify global conservation
        if total_btc_delta != 0 {
            errors.push(AuditError::new(
                "Asset Conservation",
                "Global BTC conservation violated",
                "0",
                &total_btc_delta.to_string(),
            ));
            conservation_passed = false;
        }

        if total_usdt_delta != 0 {
            errors.push(AuditError::new(
                "Asset Conservation",
                "Global USDT conservation violated",
                "0",
                &total_usdt_delta.to_string(),
            ));
            conservation_passed = false;
        }

        // Verify per-account conservation makes sense
        for (account_id, (btc_delta, usdt_delta)) in &account_deltas {
            // In a trading system, if someone gains BTC, they should lose USDT and vice versa
            // But we don't enforce this as it depends on the trading pattern
            if btc_delta.abs() > 1_000_000_000_000i128 || usdt_delta.abs() > 1_000_000_000_000i128 {
                errors.push(AuditError::new(
                    "Asset Conservation",
                    &format!("Suspicious large balance change for account {}", account_id),
                    "Reasonable balance changes",
                    &format!("BTC: {}, USDT: {}", btc_delta, usdt_delta),
                ));
            }
        }

        info!(
            "Asset conservation: {} (BTC total delta: {}, USDT total delta: {})",
            if conservation_passed { "PASS" } else { "FAIL" },
            total_btc_delta,
            total_usdt_delta
        );

        Ok(conservation_passed)
    }

    async fn verify_book_consistency(
        &self,
        matching_events: &[EventEnvelope],
        market_data_events: &[EventEnvelope],
        errors: &mut Vec<AuditError>,
    ) -> Result<bool> {
        info!("Verifying detailed book consistency");

        let mut book_state = BookState::default();
        let mut snapshots = Vec::new();
        let mut failed_snapshots = 0;
        let mut neworder_count = 0usize;

        // Collect snapshots
        for envelope in market_data_events {
            if let Event::MdL2Snapshot(snapshot) = &envelope.event {
                snapshots.push(snapshot.clone());
            }
        }

        // Collect all relevant events and sort by sequence number
        let mut events: Vec<_> = matching_events
            .iter()
            .filter_map(|e| match &e.event {
                Event::BookDelta(_) | Event::OrderAccepted(_) => Some(e.clone()),
                _ => None,
            })
            .collect();

        // Sort by sequence for proper replay
        events.sort_by_key(|e| match &e.event {
            Event::BookDelta(delta) => delta.seq_me.value(),
            Event::OrderAccepted(accepted) => accepted.seq_me.value(),
            _ => 0,
        });

        let mut snapshot_idx = 0;
        for envelope in events {
            match &envelope.event {
                Event::BookDelta(delta) => {
                    self.apply_book_delta(&mut book_state, delta);
                }
                Event::OrderAccepted(accepted) => {
                    // Only count NewOrder acceptances, not AddLiquidity
                    if accepted.is_neworder {
                        neworder_count += 1;

                        // Check if we need to verify a snapshot at this point
                        if neworder_count.is_multiple_of(100) && snapshot_idx < snapshots.len() {
                            let snapshot = &snapshots[snapshot_idx];
                            debug!(
                                "Verifying snapshot {} after {} NewOrders (expected seq_md: {})",
                                snapshot_idx + 1,
                                neworder_count,
                                snapshot.seq_md.value()
                            );
                            if !self.verify_book_snapshot(&book_state, snapshot, errors) {
                                failed_snapshots += 1;
                            }
                            snapshot_idx += 1;
                        }
                    }
                }
                _ => {}
            }
        }

        // Verify final snapshot if it exists
        if snapshot_idx < snapshots.len() {
            let snapshot = &snapshots[snapshot_idx];
            debug!(
                "Verifying final snapshot after {} NewOrders (expected seq_md: {})",
                neworder_count,
                snapshot.seq_md.value()
            );
            if !self.verify_book_snapshot(&book_state, snapshot, errors) {
                failed_snapshots += 1;
            }
        }

        let passed = failed_snapshots == 0;
        info!(
            "Book consistency: {} ({} snapshots verified, {} failed, {} NewOrders processed)",
            if passed { "PASS" } else { "FAIL" },
            snapshots.len(),
            failed_snapshots,
            neworder_count
        );

        Ok(passed)
    }

    fn verify_book_snapshot(
        &self,
        book_state: &BookState,
        snapshot: &MdL2Snapshot,
        errors: &mut Vec<AuditError>,
    ) -> bool {
        let mut snapshot_passed = true;

        // Convert book state to sorted vectors for comparison
        let actual_bids: Vec<Level> = book_state
            .bids
            .iter()
            .rev()
            .map(|(&price, &qty)| Level { price, qty })
            .collect();

        let actual_asks: Vec<Level> = book_state
            .asks
            .iter()
            .map(|(&price, &qty)| Level { price, qty })
            .collect();

        // Compare bids
        if actual_bids != snapshot.bids {
            errors.push(AuditError::new(
                "Book Consistency",
                &format!("Snapshot {} bid levels mismatch", snapshot.seq_md.value()),
                &format!("{} bid levels", actual_bids.len()),
                &format!("{} bid levels in snapshot", snapshot.bids.len()),
            ));
            snapshot_passed = false;

            // Detailed bid comparison
            for (i, (actual, expected)) in actual_bids.iter().zip(snapshot.bids.iter()).enumerate()
            {
                if actual != expected {
                    errors.push(AuditError::new(
                        "Book Consistency",
                        &format!(
                            "Snapshot {} bid level {} differs",
                            snapshot.seq_md.value(),
                            i
                        ),
                        &format!("price: {}, qty: {}", expected.price, expected.qty),
                        &format!("price: {}, qty: {}", actual.price, actual.qty),
                    ));
                }
            }
        }

        // Compare asks
        if actual_asks != snapshot.asks {
            errors.push(AuditError::new(
                "Book Consistency",
                &format!("Snapshot {} ask levels mismatch", snapshot.seq_md.value()),
                &format!("{} ask levels", actual_asks.len()),
                &format!("{} ask levels in snapshot", snapshot.asks.len()),
            ));
            snapshot_passed = false;

            // Detailed ask comparison
            for (i, (actual, expected)) in actual_asks.iter().zip(snapshot.asks.iter()).enumerate()
            {
                if actual != expected {
                    errors.push(AuditError::new(
                        "Book Consistency",
                        &format!(
                            "Snapshot {} ask level {} differs",
                            snapshot.seq_md.value(),
                            i
                        ),
                        &format!("price: {}, qty: {}", expected.price, expected.qty),
                        &format!("price: {}, qty: {}", actual.price, actual.qty),
                    ));
                }
            }
        }

        snapshot_passed
    }

    fn apply_book_delta(&self, book: &mut BookState, delta: &BookDelta) {
        let levels = match delta.side {
            Side::Buy => &mut book.bids,
            Side::Sell => &mut book.asks,
        };

        let current_qty = levels.get(&delta.price).copied().unwrap_or(0);
        let new_qty = if delta.delta_qty < 0 {
            current_qty.saturating_sub((-delta.delta_qty) as u64)
        } else {
            current_qty + delta.delta_qty as u64
        };

        if new_qty == 0 {
            levels.remove(&delta.price);
        } else {
            levels.insert(delta.price, new_qty);
        }
    }

    async fn verify_sequence_integrity(
        &self,
        matching_events: &[EventEnvelope],
        ledger_events: &[EventEnvelope],
        market_data_events: &[EventEnvelope],
        errors: &mut Vec<AuditError>,
    ) -> Result<bool> {
        info!("Verifying detailed sequence integrity");

        let me_sequences = self.extract_me_sequences(matching_events);
        let led_sequences = self.extract_led_sequences(ledger_events);
        let md_sequences = self.extract_md_sequences(market_data_events);

        let me_gaps = self.find_and_report_sequence_gaps(&me_sequences, "ME", errors);
        let led_gaps = self.find_and_report_sequence_gaps(&led_sequences, "LED", errors);
        let md_gaps = self.find_and_report_sequence_gaps(&md_sequences, "MD", errors);

        // Verify sequence starts from 1 (or appropriate starting point)
        if let Some(&first_me) = me_sequences.first() {
            if first_me != 1 {
                errors.push(AuditError::new(
                    "Sequence Integrity",
                    "ME sequence doesn't start from 1",
                    "1",
                    &first_me.to_string(),
                ));
            }
        }

        if let Some(&first_led) = led_sequences.first() {
            if first_led != 1 {
                errors.push(AuditError::new(
                    "Sequence Integrity",
                    "LED sequence doesn't start from 1",
                    "1",
                    &first_led.to_string(),
                ));
            }
        }

        let passed = me_gaps.is_empty() && led_gaps.is_empty() && md_gaps.is_empty();

        info!(
            "Sequence integrity: {} (ME: {} sequences, {} gaps; LED: {} sequences, {} gaps; MD: {} sequences, {} gaps)",
            if passed { "PASS" } else { "FAIL" },
            me_sequences.len(), me_gaps.len(),
            led_sequences.len(), led_gaps.len(),
            md_sequences.len(), md_gaps.len()
        );

        Ok(passed)
    }

    async fn verify_balance_calculations(
        &self,
        matching_events: &[EventEnvelope],
        ledger_events: &[EventEnvelope],
        errors: &mut Vec<AuditError>,
    ) -> Result<bool> {
        info!("Verifying detailed balance calculations");

        // Initialize expected balances from config
        let mut expected_balances: HashMap<String, AccountBalances> = HashMap::new();

        for account_id in self.config.maker_account_ids() {
            expected_balances.insert(
                account_id,
                AccountBalances {
                    btc: self.config.accounts.initial_balance.maker_btc as i128,
                    usdt: self.config.accounts.initial_balance.maker_usdt as i128,
                },
            );
        }

        for account_id in self.config.taker_account_ids() {
            expected_balances.insert(
                account_id,
                AccountBalances {
                    btc: self.config.accounts.initial_balance.taker_btc as i128,
                    usdt: self.config.accounts.initial_balance.taker_usdt as i128,
                },
            );
        }

        // Apply all trades to expected balances
        for envelope in matching_events {
            if let Event::Trade(trade) = &envelope.event {
                let trade_details = self.calculate_expected_trade_balance_changes(trade);

                if let Some(taker_balance) = expected_balances.get_mut(&trade.taker_account_id) {
                    taker_balance.btc += trade_details.taker_btc_delta;
                    taker_balance.usdt += trade_details.taker_usdt_delta;
                }

                if let Some(maker_balance) = expected_balances.get_mut(&trade.maker_account_id) {
                    maker_balance.btc += trade_details.maker_btc_delta;
                    maker_balance.usdt += trade_details.maker_usdt_delta;
                }
            }
        }

        // Track actual balances from ledger events
        let mut actual_balances: HashMap<String, AccountBalances> = HashMap::new();

        for envelope in ledger_events {
            if let Event::BalanceUpdated(balance) = &envelope.event {
                let account_balance = actual_balances
                    .entry(balance.account_id.clone())
                    .or_insert(AccountBalances { btc: 0, usdt: 0 });

                match balance.asset.as_str() {
                    "BTC" => account_balance.btc = balance.new_balance,
                    "USDT" => account_balance.usdt = balance.new_balance,
                    _ => {}
                }
            }
        }

        // Compare expected vs actual balances
        let mut balance_errors = 0;
        let mut negative_balances = 0;

        for (account_id, expected) in &expected_balances {
            if let Some(actual) = actual_balances.get(account_id) {
                if expected.btc != actual.btc {
                    errors.push(AuditError::new(
                        "Balance Calculation",
                        &format!("Account {} BTC balance mismatch", account_id),
                        &expected.btc.to_string(),
                        &actual.btc.to_string(),
                    ));
                    balance_errors += 1;
                }

                if expected.usdt != actual.usdt {
                    errors.push(AuditError::new(
                        "Balance Calculation",
                        &format!("Account {} USDT balance mismatch", account_id),
                        &expected.usdt.to_string(),
                        &actual.usdt.to_string(),
                    ));
                    balance_errors += 1;
                }

                // Check for negative balances
                if actual.btc < 0 {
                    errors.push(AuditError::new(
                        "Balance Validation",
                        &format!("Account {} has negative BTC balance", account_id),
                        "Non-negative balance",
                        &actual.btc.to_string(),
                    ));
                    negative_balances += 1;
                }

                if actual.usdt < 0 {
                    errors.push(AuditError::new(
                        "Balance Validation",
                        &format!("Account {} has negative USDT balance", account_id),
                        "Non-negative balance",
                        &actual.usdt.to_string(),
                    ));
                    negative_balances += 1;
                }
            } else {
                errors.push(AuditError::new(
                    "Balance Calculation",
                    &format!("Missing balance data for account {}", account_id),
                    "Balance updates for all accounts",
                    "Missing balance data",
                ));
                balance_errors += 1;
            }
        }

        let passed = balance_errors == 0 && negative_balances == 0;

        info!(
            "Balance calculation: {} ({} accounts verified, {} calculation errors, {} negative balances)",
            if passed { "PASS" } else { "FAIL" },
            expected_balances.len(),
            balance_errors,
            negative_balances
        );

        Ok(passed)
    }

    async fn verify_reproducibility(
        &self,
        matching_events: &[EventEnvelope],
        market_data_events: &[EventEnvelope],
        errors: &mut Vec<AuditError>,
    ) -> Result<bool> {
        info!("Verifying detailed reproducibility");

        let mut passed = true;

        let neworder_count = matching_events
            .iter()
            .filter(|e| {
                if let Event::OrderAccepted(accepted) = &e.event {
                    accepted.is_neworder
                } else {
                    false
                }
            })
            .count();

        let snapshot_count = market_data_events
            .iter()
            .filter(|e| matches!(e.event, Event::MdL2Snapshot(_)))
            .count();

        let expected_snapshots = (neworder_count / 100) + 1;

        if snapshot_count != expected_snapshots {
            errors.push(AuditError::new(
                "Reproducibility",
                "L2 snapshot count mismatch",
                &expected_snapshots.to_string(),
                &snapshot_count.to_string(),
            ));
            passed = false;
        }

        // Verify snapshot timing
        let snapshots: Vec<_> = market_data_events
            .iter()
            .filter_map(|e| {
                if let Event::MdL2Snapshot(snapshot) = &e.event {
                    Some(snapshot.clone())
                } else {
                    None
                }
            })
            .collect();

        for (i, snapshot) in snapshots.iter().enumerate() {
            let expected_seq = i as u64 + 1;
            if snapshot.seq_md.value() != expected_seq {
                errors.push(AuditError::new(
                    "Reproducibility",
                    &format!("Snapshot {} sequence number incorrect", i),
                    &expected_seq.to_string(),
                    &snapshot.seq_md.value().to_string(),
                ));
                passed = false;
            }
        }

        info!(
            "Reproducibility: {} ({} NewOrders -> {} total snapshots, expected {} including final snapshot)",
            if passed { "PASS" } else { "FAIL" },
            neworder_count,
            snapshot_count,
            expected_snapshots
        );

        Ok(passed)
    }

    // Helper methods for sequence extraction
    fn extract_me_sequences(&self, events: &[EventEnvelope]) -> Vec<u64> {
        let mut sequences: Vec<u64> = events
            .iter()
            .filter_map(|e| self.extract_seq_me(&e.event))
            .collect();
        sequences.sort();
        sequences.dedup();
        sequences
    }

    fn extract_led_sequences(&self, events: &[EventEnvelope]) -> Vec<u64> {
        let mut sequences: Vec<u64> = events
            .iter()
            .filter_map(|e| self.extract_seq_led(&e.event))
            .collect();
        sequences.sort();
        sequences.dedup();
        sequences
    }

    fn extract_md_sequences(&self, events: &[EventEnvelope]) -> Vec<u64> {
        let mut sequences: Vec<u64> = events
            .iter()
            .filter_map(|e| self.extract_seq_md(&e.event))
            .collect();
        sequences.sort();
        sequences.dedup();
        sequences
    }

    fn extract_seq_me(&self, event: &Event) -> Option<u64> {
        match event {
            Event::OrderAccepted(e) => Some(e.seq_me.value()),
            Event::Trade(e) => Some(e.seq_me.value()),
            Event::OrderPartiallyFilled(e) => Some(e.seq_me.value()),
            Event::OrderFilled(e) => Some(e.seq_me.value()),
            Event::OrderRested(e) => Some(e.seq_me.value()),
            Event::BookDelta(e) => Some(e.seq_me.value()),
            Event::BookSnapshot(e) => Some(e.seq_me.value()),
            _ => None,
        }
    }

    fn extract_seq_led(&self, event: &Event) -> Option<u64> {
        match event {
            Event::BalanceUpdated(e) => Some(e.seq_led.value()),
            Event::PositionUpdated(e) => Some(e.seq_led.value()),
            _ => None,
        }
    }

    fn extract_seq_md(&self, event: &Event) -> Option<u64> {
        match event {
            Event::MdL2Snapshot(e) => Some(e.seq_md.value()),
            _ => None,
        }
    }

    fn find_and_report_sequence_gaps(
        &self,
        sequences: &[u64],
        service: &str,
        errors: &mut Vec<AuditError>,
    ) -> Vec<u64> {
        let mut gaps = Vec::new();

        if sequences.is_empty() {
            return gaps;
        }

        for window in sequences.windows(2) {
            let current = window[0];
            let next = window[1];
            if next != current + 1 {
                for missing in (current + 1)..next {
                    gaps.push(missing);
                    errors.push(AuditError::new(
                        "Sequence Integrity",
                        &format!("{} sequence gap detected", service),
                        &format!("Sequence {} should follow {}", current + 1, current),
                        &format!("Missing sequence {}", missing),
                    ));
                }
            }
        }

        if !gaps.is_empty() {
            warn!(
                "Found {} sequence gaps in {}: {:?}",
                gaps.len(),
                service,
                gaps
            );
        }

        gaps
    }

    async fn write_detailed_audit_reports(
        &self,
        result: &AuditResult,
        errors: &[AuditError],
    ) -> Result<()> {
        self.write_detailed_text_report(result, errors).await?;
        self.write_detailed_json_report(result, errors).await?;
        Ok(())
    }

    async fn write_detailed_text_report(
        &self,
        result: &AuditResult,
        errors: &[AuditError],
    ) -> Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open("logs/audit.txt")?;

        writeln!(file, "CEX Demo Comprehensive Audit Report")?;
        writeln!(file, "====================================")?;
        writeln!(file)?;
        writeln!(
            file,
            "Overall Result: {}",
            if result.all_passed() {
                "✅ ALL PASSED"
            } else {
                "❌ SOME FAILED"
            }
        )?;
        writeln!(file)?;

        if !errors.is_empty() {
            writeln!(file, "Issues Found: {}", errors.len())?;
            writeln!(file, "=============")?;

            let mut error_counts = HashMap::new();
            for error in errors {
                *error_counts.entry(error.error_type.clone()).or_insert(0) += 1;
            }

            for (error_type, count) in &error_counts {
                writeln!(file, "  {}: {} issues", error_type, count)?;
            }
            writeln!(file)?;

            writeln!(file, "Detailed Issues:")?;
            writeln!(file, "===============")?;
            for (i, error) in errors.iter().enumerate() {
                writeln!(file, "{}. [{}] {}", i + 1, error.error_type, error.details)?;
                writeln!(file, "   Expected: {}", error.expected)?;
                writeln!(file, "   Actual:   {}", error.actual)?;
                writeln!(file)?;
            }
        }

        writeln!(file, "Test Results Summary:")?;
        writeln!(file, "====================")?;
        writeln!(
            file,
            "  Replica Consistency: {}",
            if result.replica_consistency_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(
            file,
            "  Trade Reconciliation: {}",
            if result.trade_reconciliation_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(
            file,
            "  Asset Conservation:   {}",
            if result.asset_conservation_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(
            file,
            "  Book Consistency:     {}",
            if result.book_consistency_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(
            file,
            "  Sequence Integrity:   {}",
            if result.sequence_integrity_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(
            file,
            "  Balance Validation:   {}",
            if result.balance_validation_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(
            file,
            "  Reproducibility:      {}",
            if result.reproducibility_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        )?;
        writeln!(file)?;

        writeln!(file, "Statistics:")?;
        writeln!(file, "===========")?;
        writeln!(file, "  Total Trades:         {}", result.total_trades)?;
        writeln!(
            file,
            "  Total Balance Updates: {}",
            result.total_balance_updates
        )?;
        writeln!(
            file,
            "  Total Book Snapshots:  {}",
            result.total_book_snapshots
        )?;
        writeln!(file)?;

        writeln!(file, "Configuration:")?;
        writeln!(file, "==============")?;
        writeln!(file, "  Symbol:               {}", self.config.symbol.name)?;
        writeln!(
            file,
            "  Test Orders:          {}",
            self.config.test.total_orders
        )?;
        writeln!(
            file,
            "  Taker Accounts:       {}",
            self.config.test.taker_accounts
        )?;
        writeln!(
            file,
            "  Maker Accounts:       {}",
            self.config.test.maker_accounts
        )?;
        writeln!(
            file,
            "  Initial Mid Price:    {}",
            self.config.symbol.init_mid
        )?;
        writeln!(
            file,
            "  Tick Size:            {}",
            self.config.symbol.tick_size
        )?;
        writeln!(
            file,
            "  Lot Size:             {}",
            self.config.symbol.lot_size
        )?;

        info!("Written detailed audit report to logs/audit.txt");
        Ok(())
    }

    async fn write_detailed_json_report(
        &self,
        result: &AuditResult,
        errors: &[AuditError],
    ) -> Result<()> {
        #[derive(serde::Serialize)]
        struct DetailedAuditReport<'a> {
            result: &'a AuditResult,
            errors: &'a [AuditError],
            error_summary: HashMap<String, usize>,
            configuration: serde_json::Value,
        }

        let mut error_summary = HashMap::new();
        for error in errors {
            *error_summary.entry(error.error_type.clone()).or_insert(0) += 1;
        }

        let config_json = serde_json::to_value(&self.config)?;

        let report = DetailedAuditReport {
            result,
            errors,
            error_summary,
            configuration: config_json,
        };

        let json = serde_json::to_string_pretty(&report)?;
        std::fs::write("logs/audit.json", json)?;

        info!("Written detailed audit report to logs/audit.json");
        Ok(())
    }
}

impl serde::Serialize for AuditError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("AuditError", 4)?;
        state.serialize_field("error_type", &self.error_type)?;
        state.serialize_field("details", &self.details)?;
        state.serialize_field("expected", &self.expected)?;
        state.serialize_field("actual", &self.actual)?;
        state.end()
    }
}
