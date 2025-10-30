use crate::bus::EventPublisher;
use crate::config::Config;
use crate::types::*;
use anyhow::Result;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use tracing::info;
use uuid::Uuid;

pub struct ApiService {
    publisher: EventPublisher,
    config: Config,
    writer: BufWriter<std::fs::File>,
    current_ts: u64,
    rng_state: u64, // Simple linear congruential generator state
}

impl ApiService {
    pub fn new(publisher: EventPublisher, config: Config) -> Self {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open("logs/api.jsonl")
            .expect("Failed to create api.jsonl");

        let seed = config.test.seed;
        Self {
            publisher,
            config,
            writer: BufWriter::new(file),
            current_ts: 1000000, // Start from a reasonable timestamp
            rng_state: seed,
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("API Service started - generating test data");

        // Step 1: Initialize order book with AddLiquidity commands
        self.initialize_order_book().await?;

        // Step 2: Generate and submit market orders
        self.generate_market_orders().await?;

        // Step 3: Send end of stream signal
        self.send_end_of_stream().await?;

        self.writer.flush()?;
        info!("API Service completed - all test data generated");
        Ok(())
    }

    async fn initialize_order_book(&mut self) -> Result<()> {
        info!("Initializing order book with liquidity");

        let (bid_prices, ask_prices) = self.config.generate_initial_price_levels();
        let maker_accounts = self.config.maker_account_ids();

        let mut liquidity_orders = 0;

        // Add bid liquidity (buy side)
        for &price in &bid_prices {
            for account_id in &maker_accounts {
                let qty = self.generate_random_qty(50, 200); // Random qty between 0.005 and 0.02 BTC
                let order_id = Uuid::new_v4().to_string();

                let add_liquidity = AddLiquidity {
                    order_id: order_id.clone(),
                    account_id: account_id.clone(),
                    symbol: self.config.symbol.name.clone(),
                    side: Side::Buy,
                    price,
                    qty,
                    ts: self.next_timestamp(),
                };

                self.submit_command(Event::CommandAddLiquidity(add_liquidity))
                    .await?;
                liquidity_orders += 1;
            }
        }

        // Add ask liquidity (sell side)
        for &price in &ask_prices {
            for account_id in &maker_accounts {
                let qty = self.generate_random_qty(50, 200); // Random qty between 0.005 and 0.02 BTC
                let order_id = Uuid::new_v4().to_string();

                let add_liquidity = AddLiquidity {
                    order_id: order_id.clone(),
                    account_id: account_id.clone(),
                    symbol: self.config.symbol.name.clone(),
                    side: Side::Sell,
                    price,
                    qty,
                    ts: self.next_timestamp(),
                };

                self.submit_command(Event::CommandAddLiquidity(add_liquidity))
                    .await?;
                liquidity_orders += 1;
            }
        }

        info!(
            "Added {} liquidity orders to initialize book",
            liquidity_orders
        );
        Ok(())
    }

    async fn generate_market_orders(&mut self) -> Result<()> {
        info!("Generating {} market orders", self.config.test.total_orders);

        let taker_accounts = self.config.taker_account_ids();
        let mid_price = self.config.symbol.init_mid;

        for i in 0..self.config.test.total_orders {
            let account_id = &taker_accounts[i % taker_accounts.len()];
            let order_id = Uuid::new_v4().to_string();

            // Randomly choose buy or sell (50/50)
            let side = if self.next_random().is_multiple_of(2) {
                Side::Buy
            } else {
                Side::Sell
            };

            let (max_quote, max_base) = match side {
                Side::Buy => {
                    // Buy order: specify max USDT to spend
                    let base_qty = self.generate_random_qty(10, 100); // 0.001 to 0.01 BTC
                    let estimated_cost = base_qty * mid_price;
                    // Add some buffer (10-50% more) to ensure execution
                    let buffer_factor = 1.1 + (self.next_random() % 40) as f64 / 100.0; // 1.1 to 1.5
                    let max_quote = (estimated_cost as f64 * buffer_factor) as u64;
                    (Some(max_quote), None)
                }
                Side::Sell => {
                    // Sell order: specify max BTC to sell
                    let max_base = self.generate_random_qty(10, 100); // 0.001 to 0.01 BTC
                    (None, Some(max_base))
                }
            };

            let new_order = NewOrder {
                order_id: order_id.clone(),
                account_id: account_id.clone(),
                symbol: self.config.symbol.name.clone(),
                side,
                max_quote,
                max_base,
                ts: self.next_timestamp(),
            };

            self.submit_command(Event::CommandNewOrder(new_order))
                .await?;

            // Progress logging
            if (i + 1) % 100 == 0 {
                info!(
                    "Generated {}/{} market orders",
                    i + 1,
                    self.config.test.total_orders
                );
            }
        }

        info!(
            "Completed generating {} market orders",
            self.config.test.total_orders
        );
        Ok(())
    }

    async fn send_end_of_stream(&mut self) -> Result<()> {
        info!("Sending end of stream signal");
        let end_of_stream = EndOfStream;
        self.submit_command(Event::CommandEndOfStream(end_of_stream))
            .await?;
        Ok(())
    }

    async fn submit_command(&mut self, event: Event) -> Result<()> {
        let envelope = EventEnvelope {
            source: "API".to_string(),
            event: event.clone(),
        };

        // Write to log file
        let json = serde_json::to_string(&envelope)?;
        writeln!(self.writer, "{}", json)?;

        // Publish to bus
        self.publisher.publish(envelope).await?;

        // Small delay to avoid overwhelming the system
        tokio::time::sleep(tokio::time::Duration::from_micros(100)).await;

        Ok(())
    }

    fn next_timestamp(&mut self) -> u64 {
        self.current_ts += 1;
        self.current_ts
    }

    // Simple linear congruential generator for deterministic randomness
    fn next_random(&mut self) -> u64 {
        // LCG parameters (same as used in Numerical Recipes)
        const A: u64 = 1664525;
        const C: u64 = 1013904223;
        const M: u64 = 1u64 << 32;

        self.rng_state = (A.wrapping_mul(self.rng_state).wrapping_add(C)) % M;
        self.rng_state
    }

    fn generate_random_qty(&mut self, min_qty: u64, max_qty: u64) -> u64 {
        let range = max_qty - min_qty;
        if range == 0 {
            return min_qty;
        }
        min_qty + (self.next_random() % range)
    }

    // Generate random price around a base price with some variance
    #[allow(dead_code)]
    fn generate_random_price_near(&mut self, base_price: u64, variance_pct: u32) -> u64 {
        let variance = (base_price * variance_pct as u64) / 100;
        let min_price = base_price.saturating_sub(variance);
        let max_price = base_price + variance;

        if min_price >= max_price {
            return base_price;
        }

        let range = max_price - min_price;
        min_price + (self.next_random() % range)
    }
}
