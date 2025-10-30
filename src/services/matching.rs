use crate::bus::{EventPublisher, EventReceiver};
use crate::config::Config;
use crate::types::*;
use anyhow::Result;
use std::collections::{BTreeMap, VecDeque};
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::Path;
use tracing::{debug, info};

#[derive(Debug, Clone)]
struct OrderRef {
    order_id: String,
    account_id: String,
    qty: Qty,
}

#[derive(Debug, Default)]
struct OrderBook {
    bids: BTreeMap<Price, VecDeque<OrderRef>>, // Price -> Queue of orders
    asks: BTreeMap<Price, VecDeque<OrderRef>>,
}

pub struct MatchingEngine {
    receiver: EventReceiver,
    publisher: EventPublisher,
    config: Config,
    seq_me: Seq,
    book: OrderBook,
    writer: BufWriter<std::fs::File>,
    current_ts: u64,
}

impl MatchingEngine {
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
            .expect("Failed to create matching log file");

        Self {
            receiver,
            publisher,
            config,
            seq_me: Seq(0),
            book: OrderBook::default(),
            writer: BufWriter::new(file),
            current_ts: 0,
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Matching Engine started");

        loop {
            let envelope = self.receiver.recv().await?;
            self.current_ts = self.extract_timestamp(&envelope.event);

            match envelope.event {
                Event::CommandAddLiquidity(cmd) => {
                    self.handle_add_liquidity(cmd).await?;
                }
                Event::CommandNewOrder(cmd) => {
                    self.handle_new_order(cmd).await?;
                }
                Event::CommandEndOfStream(_) => {
                    info!("End of stream received, shutting down matching engine");
                    self.emit_final_book_snapshot().await?;
                    break;
                }
                _ => {
                    // Ignore other events
                }
            }
        }

        self.writer.flush()?;
        info!("Matching Engine stopped");
        Ok(())
    }

    async fn handle_add_liquidity(&mut self, cmd: AddLiquidity) -> Result<()> {
        debug!("Processing AddLiquidity: {:?}", cmd);

        self.seq_me.increment();
        let current_seq = self.seq_me;

        // Emit OrderAccepted
        let accepted = OrderAccepted {
            order_id: cmd.order_id.clone(),
            is_neworder: false,
            symbol: cmd.symbol.clone(),
            side: cmd.side,
            ts: cmd.ts,
            seq_me: current_seq,
        };
        self.emit_event(Event::OrderAccepted(accepted)).await?;

        // Add to book
        self.add_to_book(
            cmd.side,
            cmd.price,
            OrderRef {
                order_id: cmd.order_id.clone(),
                account_id: cmd.account_id.clone(),
                qty: cmd.qty,
            },
        );

        // Emit OrderRested
        let rested = OrderRested {
            order_id: cmd.order_id.clone(),
            price: cmd.price,
            side: cmd.side,
            qty: cmd.qty,
            ts: cmd.ts,
            seq_me: current_seq,
        };
        self.emit_event(Event::OrderRested(rested)).await?;

        // Emit BookDelta
        let delta = BookDelta {
            symbol: cmd.symbol,
            side: cmd.side,
            price: cmd.price,
            delta_qty: cmd.qty as i64,
            ts: cmd.ts,
            seq_me: current_seq,
        };
        self.emit_event(Event::BookDelta(delta)).await?;

        Ok(())
    }

    async fn handle_new_order(&mut self, cmd: NewOrder) -> Result<()> {
        debug!("Processing NewOrder: {:?}", cmd);

        self.seq_me.increment();
        let accepted_seq = self.seq_me;

        // Emit OrderAccepted
        let accepted = OrderAccepted {
            order_id: cmd.order_id.clone(),
            is_neworder: true,
            symbol: cmd.symbol.clone(),
            side: cmd.side,
            ts: cmd.ts,
            seq_me: accepted_seq,
        };
        self.emit_event(Event::OrderAccepted(accepted)).await?;

        // Execute market order against book
        let filled_qty = self.execute_market_order(&cmd).await?;

        // Determine final status
        if filled_qty == 0 {
            // No execution - order terminates
            self.seq_me.increment();
            let filled = OrderFilled {
                order_id: cmd.order_id,
                ts: cmd.ts,
                seq_me: self.seq_me,
            };
            self.emit_event(Event::OrderFilled(filled)).await?;
        } else {
            // Some execution occurred - market orders always terminate
            self.seq_me.increment();
            let filled = OrderFilled {
                order_id: cmd.order_id,
                ts: cmd.ts,
                seq_me: self.seq_me,
            };
            self.emit_event(Event::OrderFilled(filled)).await?;
        }

        Ok(())
    }

    async fn execute_market_order(&mut self, cmd: &NewOrder) -> Result<Qty> {
        let mut total_filled = 0u64;
        let mut remaining_quote = cmd.max_quote.unwrap_or(u64::MAX);
        let mut remaining_base = cmd.max_base.unwrap_or(u64::MAX);

        let (take_side, book_levels) = match cmd.side {
            Side::Buy => (Side::Buy, self.get_ask_levels()),
            Side::Sell => (Side::Sell, self.get_bid_levels()),
        };

        for (price, _) in book_levels {
            if remaining_quote == 0 || remaining_base == 0 {
                break;
            }

            while let Some(executable_qty) =
                self.get_executable_qty(take_side, price, remaining_quote, remaining_base)
            {
                if executable_qty == 0 {
                    break;
                }

                let maker_ref = self.get_front_maker(cmd.side, price)?;
                if maker_ref.is_none() {
                    break;
                }
                let mut maker_ref = maker_ref.unwrap();

                let actual_qty = executable_qty.min(maker_ref.qty);
                if actual_qty == 0 {
                    break;
                }

                // Generate trade
                self.seq_me.increment();
                let trade = Trade {
                    trade_id: String::new(), // Will be set after creation
                    symbol: cmd.symbol.clone(),
                    side: cmd.side,
                    price,
                    qty: actual_qty,
                    taker_order_id: cmd.order_id.clone(),
                    maker_order_id: maker_ref.order_id.clone(),
                    taker_account_id: cmd.account_id.clone(),
                    maker_account_id: maker_ref.account_id.clone(),
                    ts: cmd.ts,
                    seq_me: self.seq_me,
                };

                // Generate trade ID
                let mut trade_with_id = trade.clone();
                trade_with_id.trade_id = trade_with_id.generate_id();

                self.emit_event(Event::Trade(trade_with_id)).await?;

                // Update maker order
                maker_ref.qty -= actual_qty;
                self.update_front_maker(cmd.side, price, maker_ref);

                // Update book and emit delta
                let delta = BookDelta {
                    symbol: cmd.symbol.clone(),
                    side: cmd.side.opposite(),
                    price,
                    delta_qty: -(actual_qty as i64),
                    ts: cmd.ts,
                    seq_me: self.seq_me,
                };
                self.emit_event(Event::BookDelta(delta)).await?;

                // Update remaining amounts
                match take_side {
                    Side::Buy => {
                        let cost = actual_qty * price;
                        remaining_quote = remaining_quote.saturating_sub(cost);
                    }
                    Side::Sell => {
                        remaining_base = remaining_base.saturating_sub(actual_qty);
                    }
                }

                total_filled += actual_qty;
            }
        }

        Ok(total_filled)
    }

    fn get_executable_qty(
        &self,
        side: Side,
        price: Price,
        remaining_quote: u64,
        remaining_base: u64,
    ) -> Option<Qty> {
        match side {
            Side::Buy => {
                if remaining_quote < price {
                    None
                } else {
                    Some(remaining_quote / price)
                }
            }
            Side::Sell => Some(remaining_base),
        }
    }

    fn get_ask_levels(&self) -> Vec<(Price, usize)> {
        self.book
            .asks
            .iter()
            .map(|(&price, queue)| (price, queue.len()))
            .collect()
    }

    fn get_bid_levels(&self) -> Vec<(Price, usize)> {
        self.book
            .bids
            .iter()
            .rev()
            .map(|(&price, queue)| (price, queue.len()))
            .collect()
    }

    fn get_front_maker(&self, taker_side: Side, price: Price) -> Result<Option<OrderRef>> {
        let queue = match taker_side {
            Side::Buy => self.book.asks.get(&price),
            Side::Sell => self.book.bids.get(&price),
        };

        Ok(queue.and_then(|q| q.front().cloned()))
    }

    fn update_front_maker(&mut self, taker_side: Side, price: Price, updated_ref: OrderRef) {
        let queue = match taker_side {
            Side::Buy => self.book.asks.get_mut(&price),
            Side::Sell => self.book.bids.get_mut(&price),
        };

        if let Some(queue) = queue {
            if updated_ref.qty == 0 {
                queue.pop_front();
                if queue.is_empty() {
                    match taker_side {
                        Side::Buy => {
                            self.book.asks.remove(&price);
                        }
                        Side::Sell => {
                            self.book.bids.remove(&price);
                        }
                    }
                }
            } else if let Some(front) = queue.front_mut() {
                *front = updated_ref;
            }
        }
    }

    fn add_to_book(&mut self, side: Side, price: Price, order_ref: OrderRef) {
        let queue = match side {
            Side::Buy => self.book.bids.entry(price).or_default(),
            Side::Sell => self.book.asks.entry(price).or_default(),
        };
        queue.push_back(order_ref);
    }

    async fn emit_final_book_snapshot(&mut self) -> Result<()> {
        self.seq_me.increment();

        let bids = self
            .book
            .bids
            .iter()
            .rev()
            .map(|(&price, queue)| Level {
                price,
                qty: queue.iter().map(|o| o.qty).sum(),
            })
            .collect();

        let asks = self
            .book
            .asks
            .iter()
            .map(|(&price, queue)| Level {
                price,
                qty: queue.iter().map(|o| o.qty).sum(),
            })
            .collect();

        let snapshot = BookSnapshot {
            symbol: self.config.symbol.name.clone(),
            bids,
            asks,
            ts: self.current_ts,
            seq_me: self.seq_me,
        };

        self.emit_event(Event::BookSnapshot(snapshot)).await?;
        Ok(())
    }

    async fn emit_event(&mut self, event: Event) -> Result<()> {
        let envelope = EventEnvelope {
            source: "ME".to_string(),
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
            Event::CommandNewOrder(cmd) => cmd.ts,
            Event::CommandAddLiquidity(cmd) => cmd.ts,
            Event::CommandEndOfStream(_) => self.current_ts,
            _ => self.current_ts,
        }
    }
}
