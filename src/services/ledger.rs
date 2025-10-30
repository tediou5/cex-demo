use crate::bus::{EventPublisher, EventReceiver};
use crate::config::Config;
use crate::types::*;
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::Path;
use tracing::{debug, info, warn};

pub struct LedgerService {
    receiver: EventReceiver,
    publisher: EventPublisher,
    config: Config,
    seq_led: Seq,
    balances: HashMap<(String, String), i128>, // (account_id, asset) -> balance
    processed_trades: HashSet<String>,         // trade_id set for idempotency
    writer: BufWriter<std::fs::File>,
    current_ts: u64,
}

impl LedgerService {
    pub fn new(
        receiver: EventReceiver,
        publisher: EventPublisher,
        config: Config,
        log_path: impl AsRef<Path>,
    ) -> Self {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(log_path)
            .expect("Failed to create ledger log file");

        let mut service = Self {
            receiver,
            publisher,
            config,
            seq_led: Seq(0),
            balances: HashMap::new(),
            processed_trades: HashSet::new(),
            writer: BufWriter::new(file),
            current_ts: 0,
        };

        service.initialize_balances();
        service
    }

    fn initialize_balances(&mut self) {
        let maker_accounts = self.config.maker_account_ids();
        let taker_accounts = self.config.taker_account_ids();

        // Initialize maker balances
        for account_id in maker_accounts {
            self.balances.insert(
                (account_id.clone(), "BTC".to_string()),
                self.config.accounts.initial_balance.maker_btc as i128,
            );
            self.balances.insert(
                (account_id, "USDT".to_string()),
                self.config.accounts.initial_balance.maker_usdt as i128,
            );
        }

        // Initialize taker balances
        for account_id in taker_accounts {
            self.balances.insert(
                (account_id.clone(), "BTC".to_string()),
                self.config.accounts.initial_balance.taker_btc as i128,
            );
            self.balances.insert(
                (account_id, "USDT".to_string()),
                self.config.accounts.initial_balance.taker_usdt as i128,
            );
        }

        info!(
            "Initialized balances for {} accounts",
            self.config.test.maker_accounts + self.config.test.taker_accounts
        );
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Ledger Service started");

        loop {
            let envelope = self.receiver.recv_filtered().await?;
            self.current_ts = self.extract_timestamp(&envelope.event);

            match envelope.event {
                Event::Trade(trade) => {
                    self.handle_trade(trade).await?;
                }
                Event::CommandEndOfStream(_) => {
                    info!("End of stream received, shutting down ledger service");
                    break;
                }
                _ => {
                    // Ignore other events
                }
            }
        }

        self.writer.flush()?;
        info!("Ledger Service stopped");
        Ok(())
    }

    async fn handle_trade(&mut self, trade: Trade) -> Result<()> {
        // Check for idempotency
        if self.processed_trades.contains(&trade.trade_id) {
            debug!("Trade {} already processed, skipping", trade.trade_id);
            return Ok(());
        }

        debug!("Processing trade: {:?}", trade);
        self.processed_trades.insert(trade.trade_id.clone());

        // Calculate balance changes based on trade side
        match trade.side {
            Side::Buy => {
                // Taker is buying BTC with USDT
                // Taker: -USDT (cost), +BTC (qty)
                // Maker: +USDT (cost), -BTC (qty)
                let cost = trade.price as i128 * trade.qty as i128;

                self.apply_balance_delta(&trade.taker_account_id, "USDT", -cost, &trade)
                    .await?;

                self.apply_balance_delta(&trade.taker_account_id, "BTC", trade.qty as i128, &trade)
                    .await?;

                self.apply_balance_delta(&trade.maker_account_id, "USDT", cost, &trade)
                    .await?;

                self.apply_balance_delta(
                    &trade.maker_account_id,
                    "BTC",
                    -(trade.qty as i128),
                    &trade,
                )
                .await?;
            }
            Side::Sell => {
                // Taker is selling BTC for USDT
                // Taker: -BTC (qty), +USDT (cost)
                // Maker: +BTC (qty), -USDT (cost)
                let cost = trade.price as i128 * trade.qty as i128;

                self.apply_balance_delta(
                    &trade.taker_account_id,
                    "BTC",
                    -(trade.qty as i128),
                    &trade,
                )
                .await?;

                self.apply_balance_delta(&trade.taker_account_id, "USDT", cost, &trade)
                    .await?;

                self.apply_balance_delta(&trade.maker_account_id, "BTC", trade.qty as i128, &trade)
                    .await?;

                self.apply_balance_delta(&trade.maker_account_id, "USDT", -cost, &trade)
                    .await?;
            }
        }

        // Optionally emit position updates for both accounts
        self.emit_position_update(&trade.taker_account_id, &trade)
            .await?;
        self.emit_position_update(&trade.maker_account_id, &trade)
            .await?;

        Ok(())
    }

    async fn apply_balance_delta(
        &mut self,
        account_id: &str,
        asset: &str,
        delta: i128,
        trade: &Trade,
    ) -> Result<()> {
        let key = (account_id.to_string(), asset.to_string());
        let current_balance = self.balances.get(&key).copied().unwrap_or(0);
        let new_balance = current_balance + delta;

        // Check for negative balance (optional warning)
        if new_balance < 0 {
            warn!(
                "Negative balance detected: account={}, asset={}, balance={}",
                account_id, asset, new_balance
            );
        }

        // Update internal state
        self.balances.insert(key, new_balance);

        // Emit BalanceUpdated event
        self.seq_led.increment();
        let balance_updated = BalanceUpdated {
            account_id: account_id.to_string(),
            asset: asset.to_string(),
            delta,
            new_balance,
            ts: trade.ts,
            seq_led: self.seq_led,
        };

        self.emit_event(Event::BalanceUpdated(balance_updated))
            .await?;
        Ok(())
    }

    async fn emit_position_update(&mut self, account_id: &str, trade: &Trade) -> Result<()> {
        let btc_key = (account_id.to_string(), "BTC".to_string());
        let usdt_key = (account_id.to_string(), "USDT".to_string());

        let base_qty = self.balances.get(&btc_key).copied().unwrap_or(0);
        let quote_qty = self.balances.get(&usdt_key).copied().unwrap_or(0);

        self.seq_led.increment();
        let position_updated = PositionUpdated {
            account_id: account_id.to_string(),
            symbol: trade.symbol.clone(),
            base_qty,
            quote_qty,
            ts: trade.ts,
            seq_led: self.seq_led,
        };

        self.emit_event(Event::PositionUpdated(position_updated))
            .await?;
        Ok(())
    }

    async fn emit_event(&mut self, event: Event) -> Result<()> {
        let envelope = EventEnvelope {
            source: "LED".to_string(),
            event: event.clone(),
        };

        // Write to log file
        let json = serde_json::to_string(&envelope)?;
        writeln!(self.writer, "{}", json)?;

        // Publish to bus
        self.publisher.publish(envelope).await?;
        Ok(())
    }

    fn extract_timestamp(&self, event: &Event) -> u64 {
        match event {
            Event::Trade(trade) => trade.ts,
            Event::CommandEndOfStream(_) => self.current_ts,
            _ => self.current_ts,
        }
    }

    // Helper methods for debugging and audit
    #[allow(dead_code)]
    pub fn get_balance(&self, account_id: &str, asset: &str) -> i128 {
        let key = (account_id.to_string(), asset.to_string());
        self.balances.get(&key).copied().unwrap_or(0)
    }

    #[allow(dead_code)]
    pub fn get_all_balances(&self) -> &HashMap<(String, String), i128> {
        &self.balances
    }

    #[allow(dead_code)]
    pub fn get_total_asset_balance(&self, asset: &str) -> i128 {
        self.balances
            .iter()
            .filter(|((_, a), _)| a == asset)
            .map(|(_, balance)| *balance)
            .sum()
    }
}
