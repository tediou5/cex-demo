use serde::{Deserialize, Serialize};

// Basic types
pub type Price = u64; // Minimum price unit, e.g., 1 = 0.01 USDT
pub type Qty = u64; // Minimum quantity unit, e.g., 1 = 0.0001 BTC

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Price,
    pub qty: Qty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Seq(pub u64); // Monotonic sequence number

// Commands (API -> Bus)
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct NewOrder {
    pub order_id: String,   // UUID string
    pub account_id: String, // taker_i
    pub symbol: String,     // "BTCUSDT"
    pub side: Side,
    pub max_quote: Option<u64>, // Buy: max USDT to spend (required for buy)
    pub max_base: Option<u64>,  // Sell: max BTC to sell (required for sell)
    pub ts: u64,                // Monotonic simulated timestamp
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AddLiquidity {
    pub order_id: String,
    pub account_id: String, // maker_i
    pub symbol: String,     // "BTCUSDT"
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
    pub ts: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndOfStream;

// Matching Engine Events
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderAccepted {
    pub order_id: String,
    pub is_neworder: bool, // true: NewOrder; false: AddLiquidity
    pub symbol: String,
    pub side: Side,
    pub ts: u64,
    pub seq_me: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Trade {
    pub trade_id: String, // Hash of (seq_me, taker_id, maker_id, price, qty)
    pub symbol: String,
    pub side: Side, // Taker's direction
    pub price: Price,
    pub qty: Qty,
    pub taker_order_id: String,
    pub maker_order_id: String,
    pub taker_account_id: String,
    pub maker_account_id: String,
    pub ts: u64,
    pub seq_me: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderPartiallyFilled {
    pub order_id: String,
    pub filled: Qty,
    pub remaining: Qty,
    pub ts: u64,
    pub seq_me: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderFilled {
    pub order_id: String,
    pub ts: u64,
    pub seq_me: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderRested {
    pub order_id: String,
    pub price: Price,
    pub side: Side,
    pub qty: Qty,
    pub ts: u64,
    pub seq_me: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BookDelta {
    pub symbol: String,
    pub side: Side,
    pub price: Price,
    pub delta_qty: i64, // Positive for add, negative for remove
    pub ts: u64,
    pub seq_me: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BookSnapshot {
    pub symbol: String,
    pub bids: Vec<Level>, // Sorted by price descending
    pub asks: Vec<Level>, // Sorted by price ascending
    pub ts: u64,
    pub seq_me: Seq,
}

// Ledger Events
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BalanceUpdated {
    pub account_id: String,
    pub asset: String, // "BTC" | "USDT"
    pub delta: i128,
    pub new_balance: i128,
    pub ts: u64,
    pub seq_led: Seq,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PositionUpdated {
    // For spot: optional; kept for structure alignment
    pub account_id: String,
    pub symbol: String,
    pub base_qty: i128,  // BTC
    pub quote_qty: i128, // USDT
    pub ts: u64,
    pub seq_led: Seq,
}

// Market Data Events
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MdTrade(pub Trade); // Copy of Trade

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MdL2Snapshot {
    // Every 100 NewOrders + final
    pub symbol: String,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub ts: u64,
    pub seq_md: Seq, // Market data service internal sequence
}

// Event Union
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Event {
    // Commands
    CommandNewOrder(NewOrder),
    CommandAddLiquidity(AddLiquidity),
    CommandEndOfStream(EndOfStream),

    // Matching outputs
    OrderAccepted(OrderAccepted),
    Trade(Trade),
    OrderPartiallyFilled(OrderPartiallyFilled),
    OrderFilled(OrderFilled),
    OrderRested(OrderRested),
    BookDelta(BookDelta),
    BookSnapshot(BookSnapshot),

    // Ledger outputs
    BalanceUpdated(BalanceUpdated),
    PositionUpdated(PositionUpdated),

    // Market data outputs
    MdTrade(MdTrade),
    MdL2Snapshot(MdL2Snapshot),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DedupInfo {
    pub variant: &'static str,
    pub seq: u64,
}

impl Event {
    pub fn dedup_info(&self) -> Option<DedupInfo> {
        match self {
            Event::OrderAccepted(ev) => Some(DedupInfo {
                variant: "OrderAccepted",
                seq: ev.seq_me.value(),
            }),
            Event::Trade(ev) => Some(DedupInfo {
                variant: "Trade",
                seq: ev.seq_me.value(),
            }),
            Event::OrderPartiallyFilled(ev) => Some(DedupInfo {
                variant: "OrderPartiallyFilled",
                seq: ev.seq_me.value(),
            }),
            Event::OrderFilled(ev) => Some(DedupInfo {
                variant: "OrderFilled",
                seq: ev.seq_me.value(),
            }),
            Event::OrderRested(ev) => Some(DedupInfo {
                variant: "OrderRested",
                seq: ev.seq_me.value(),
            }),
            Event::BookDelta(ev) => Some(DedupInfo {
                variant: "BookDelta",
                seq: ev.seq_me.value(),
            }),
            Event::BookSnapshot(ev) => Some(DedupInfo {
                variant: "BookSnapshot",
                seq: ev.seq_me.value(),
            }),
            Event::BalanceUpdated(ev) => Some(DedupInfo {
                variant: "BalanceUpdated",
                seq: ev.seq_led.value(),
            }),
            Event::PositionUpdated(ev) => Some(DedupInfo {
                variant: "PositionUpdated",
                seq: ev.seq_led.value(),
            }),
            Event::MdTrade(md_trade) => Some(DedupInfo {
                variant: "MdTrade",
                seq: md_trade.0.seq_me.value(),
            }),
            Event::MdL2Snapshot(ev) => Some(DedupInfo {
                variant: "MdL2Snapshot",
                seq: ev.seq_md.value(),
            }),
            Event::CommandNewOrder(_)
            | Event::CommandAddLiquidity(_)
            | Event::CommandEndOfStream(_) => None,
        }
    }
}

// Event envelope with source identification
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventEnvelope {
    pub source: String, // "API" | "ME" | "LED" | "MD"
    pub event: Event,
}

// Utility implementations
impl Seq {
    pub fn increment(&mut self) {
        self.0 += 1;
    }

    pub fn value(&self) -> u64 {
        self.0
    }
}

impl From<u64> for Seq {
    fn from(value: u64) -> Self {
        Seq(value)
    }
}

impl std::fmt::Display for Seq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Side {
    pub fn opposite(&self) -> Side {
        match self {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }
}

// Helper functions for trade ID generation
impl Trade {
    pub fn generate_id(&self) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.seq_me.0.to_be_bytes());
        hasher.update(self.taker_order_id.as_bytes());
        hasher.update(self.maker_order_id.as_bytes());
        hasher.update(&self.price.to_be_bytes());
        hasher.update(&self.qty.to_be_bytes());
        hasher.finalize().to_hex().to_string()
    }
}

// Audit result structure for clean output
#[derive(Debug, Serialize, Deserialize)]
pub struct AuditResult {
    pub replica_consistency_passed: bool,
    pub trade_reconciliation_passed: bool,
    pub asset_conservation_passed: bool,
    pub book_consistency_passed: bool,
    pub sequence_integrity_passed: bool,
    pub balance_validation_passed: bool,
    pub reproducibility_passed: bool,
    pub total_trades: usize,
    pub total_balance_updates: usize,
    pub total_book_snapshots: usize,
}

impl AuditResult {
    pub fn all_passed(self) -> anyhow::Result<()> {
        self.print_summary();
        if self.replica_consistency_passed
            && self.trade_reconciliation_passed
            && self.asset_conservation_passed
            && self.book_consistency_passed
            && self.sequence_integrity_passed
            && self.balance_validation_passed
            && self.reproducibility_passed
        {
            println!("✅ CEX Demo completed successfully - ALL AUDIT CHECKS PASSED");
            println!("📊 Audit summary:");
            Ok(())
        } else {
            println!(
                "❌ CEX Demo completed but AUDIT CHECKS FAILED\n
                📊 Audit summary:\n
                Check logs/audit.txt for detailed audit results"
            );
            Err(anyhow::anyhow!("Audit checks failed"))
        }
    }

    pub fn print_summary(&self) {
        println!(
            "  Replica Consistency: {}",
            if self.replica_consistency_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!(
            "  Trade Reconciliation: {}",
            if self.trade_reconciliation_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!(
            "  Asset Conservation: {}",
            if self.asset_conservation_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!(
            "  Book Consistency: {}",
            if self.book_consistency_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!(
            "  Sequence Integrity: {}",
            if self.sequence_integrity_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!(
            "  Balance Validation: {}",
            if self.balance_validation_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!(
            "  Reproducibility: {}",
            if self.reproducibility_passed {
                "✅ PASS"
            } else {
                "❌ FAIL"
            }
        );
        println!("  Total Trades: {}", self.total_trades);
        println!("  Total Balance Updates: {}", self.total_balance_updates);
        println!("  Total Book Snapshots: {}", self.total_book_snapshots);
    }
}
