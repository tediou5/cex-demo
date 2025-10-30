use crate::bus::{EventPublisher, EventReceiver};
use crate::config::Config;
use crate::types::*;
use anyhow::Result;
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::Path;
use tracing::{debug, info};

#[derive(Debug, Default)]
struct LocalOrderBook {
    bids: BTreeMap<Price, Qty>, // Price -> Total quantity
    asks: BTreeMap<Price, Qty>,
}

pub struct MarketDataService {
    receiver: EventReceiver,
    publisher: EventPublisher,
    config: Config,
    seq_md: Seq,
    book: LocalOrderBook,
    neworder_count: usize,
    writer: BufWriter<std::fs::File>,
    current_ts: u64,
}

impl MarketDataService {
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
            .expect("Failed to create market data log file");

        Self {
            receiver,
            publisher,
            config,
            seq_md: Seq(0),
            book: LocalOrderBook::default(),
            neworder_count: 0,
            writer: BufWriter::new(file),
            current_ts: 0,
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Market Data Service started");

        loop {
            let envelope = self.receiver.recv_filtered().await?;
            self.current_ts = self.extract_timestamp(&envelope.event);

            match envelope.event {
                Event::BookDelta(delta) => {
                    self.handle_book_delta(delta).await?;
                }
                Event::Trade(trade) => {
                    self.handle_trade(trade).await?;
                }
                Event::OrderAccepted(accepted) => {
                    self.handle_order_accepted(accepted).await?;
                }
                Event::BalanceUpdated(balance) => {
                    self.handle_balance_updated(balance).await?;
                }
                Event::PositionUpdated(position) => {
                    self.handle_position_updated(position).await?;
                }
                Event::CommandEndOfStream(_) => {
                    info!("End of stream received, shutting down market data service");
                    self.emit_final_snapshot().await?;
                    break;
                }
                _ => {
                    // Ignore other events
                }
            }
        }

        self.writer.flush()?;
        info!("Market Data Service stopped");
        Ok(())
    }

    async fn handle_book_delta(&mut self, delta: BookDelta) -> Result<()> {
        debug!("Processing BookDelta: {:?}", delta);

        // Update local book
        let price_levels = match delta.side {
            Side::Buy => &mut self.book.bids,
            Side::Sell => &mut self.book.asks,
        };

        let current_qty = price_levels.get(&delta.price).copied().unwrap_or(0);
        let new_qty = if delta.delta_qty < 0 {
            current_qty.saturating_sub((-delta.delta_qty) as u64)
        } else {
            current_qty + delta.delta_qty as u64
        };

        if new_qty == 0 {
            price_levels.remove(&delta.price);
        } else {
            price_levels.insert(delta.price, new_qty);
        }

        debug!(
            "Updated book: {} {} @ {} -> {} (delta: {})",
            delta.side as u8, delta.symbol, delta.price, new_qty, delta.delta_qty
        );

        Ok(())
    }

    async fn handle_trade(&mut self, trade: Trade) -> Result<()> {
        debug!("Forwarding trade: {}", trade.trade_id);

        // Forward trade as MdTrade
        let md_trade = MdTrade(trade);
        self.emit_event(Event::MdTrade(md_trade)).await?;

        Ok(())
    }

    async fn handle_order_accepted(&mut self, accepted: OrderAccepted) -> Result<()> {
        debug!("Processing OrderAccepted: {}", accepted.order_id);

        // Only count NewOrder acceptances, not AddLiquidity
        if accepted.is_neworder {
            self.neworder_count += 1;
            debug!(
                "NewOrder count: {} (next snapshot at {})",
                self.neworder_count,
                ((self.neworder_count / 100) + 1) * 100
            );

            // Emit snapshot every 100 NewOrders
            if self.neworder_count.is_multiple_of(100) {
                info!(
                    "Emitting L2 snapshot #{} after {} NewOrders",
                    self.neworder_count / 100,
                    self.neworder_count
                );
                self.emit_l2_snapshot().await?;
            }
        }

        Ok(())
    }

    async fn handle_balance_updated(&mut self, balance: BalanceUpdated) -> Result<()> {
        debug!("Direct write BalanceUpdated: {}", balance.account_id);

        // Write directly to file without emitting event (as per spec)
        let envelope = EventEnvelope {
            source: "LED".to_string(), // Keep original source
            event: Event::BalanceUpdated(balance),
        };

        let json = serde_json::to_string(&envelope)?;
        writeln!(self.writer, "{}", json)?;

        Ok(())
    }

    async fn handle_position_updated(&mut self, position: PositionUpdated) -> Result<()> {
        debug!("Direct write PositionUpdated: {}", position.account_id);

        // Write directly to file without emitting event (as per spec)
        let envelope = EventEnvelope {
            source: "LED".to_string(), // Keep original source
            event: Event::PositionUpdated(position),
        };

        let json = serde_json::to_string(&envelope)?;
        writeln!(self.writer, "{}", json)?;

        Ok(())
    }

    async fn emit_l2_snapshot(&mut self) -> Result<()> {
        self.seq_md.increment();

        let bids = self
            .book
            .bids
            .iter()
            .rev() // Highest price first for bids
            .map(|(&price, &qty)| Level { price, qty })
            .collect();

        let asks = self
            .book
            .asks
            .iter() // Lowest price first for asks
            .map(|(&price, &qty)| Level { price, qty })
            .collect();

        let snapshot = MdL2Snapshot {
            symbol: self.config.symbol.name.clone(),
            bids,
            asks,
            ts: self.current_ts,
            seq_md: self.seq_md,
        };

        debug!(
            "Generated L2 snapshot with {} bids, {} asks",
            snapshot.bids.len(),
            snapshot.asks.len()
        );

        self.emit_event(Event::MdL2Snapshot(snapshot)).await?;
        Ok(())
    }

    async fn emit_final_snapshot(&mut self) -> Result<()> {
        // Always emit a final snapshot regardless of count
        info!(
            "Emitting final L2 snapshot after {} NewOrders",
            self.neworder_count
        );
        self.emit_l2_snapshot().await?;
        Ok(())
    }

    async fn emit_event(&mut self, event: Event) -> Result<()> {
        let envelope = EventEnvelope {
            source: "MD".to_string(),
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
            Event::BookDelta(delta) => delta.ts,
            Event::Trade(trade) => trade.ts,
            Event::OrderAccepted(accepted) => accepted.ts,
            Event::BalanceUpdated(balance) => balance.ts,
            Event::PositionUpdated(position) => position.ts,
            Event::CommandEndOfStream(_) => self.current_ts,
            _ => self.current_ts,
        }
    }

    // Debug helper methods
    #[allow(dead_code)]
    fn get_best_bid(&self) -> Option<(Price, Qty)> {
        self.book
            .bids
            .iter()
            .next_back()
            .map(|(&price, &qty)| (price, qty))
    }

    #[allow(dead_code)]
    fn get_best_ask(&self) -> Option<(Price, Qty)> {
        self.book
            .asks
            .iter()
            .next()
            .map(|(&price, &qty)| (price, qty))
    }

    #[allow(dead_code)]
    fn get_spread(&self) -> Option<Price> {
        match (self.get_best_ask(), self.get_best_bid()) {
            (Some((ask_price, _)), Some((bid_price, _))) => {
                Some(ask_price.saturating_sub(bid_price))
            }
            _ => None,
        }
    }

    #[allow(dead_code)]
    fn get_book_depth(&self) -> (usize, usize) {
        (self.book.bids.len(), self.book.asks.len())
    }
}
