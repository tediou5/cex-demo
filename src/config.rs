use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::fs;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub bus: BusConfig,
    pub symbol: SymbolConfig,
    pub fees: FeesConfig,
    pub test: TestConfig,
    pub accounts: AccountsConfig,
    pub logging: LoggingConfig,
    #[serde(default)]
    pub service_replicas: ServiceReplicaConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BusConfig {
    pub capacity: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolConfig {
    pub name: String,
    pub tick_size: u64,          // 1 = 0.01 USDT
    pub lot_size: u64,           // 1 = 0.0001 BTC
    pub init_mid: u64,           // Initial mid price
    pub levels_each_side: usize, // Number of price levels on each side of the book
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeesConfig {
    pub maker_bps: u16, // Basis points (0.01%)
    pub taker_bps: u16, // Basis points (0.01%)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestConfig {
    pub seed: u64,
    pub total_orders: usize,
    pub taker_accounts: usize,
    pub maker_accounts: usize,
    pub taker_ratio: f64, // Ratio of taker orders (0.0 to 1.0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountsConfig {
    pub initial_balance: InitialBalanceConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InitialBalanceConfig {
    pub maker_btc: u64,  // BTC balance per maker (in minimum units)
    pub maker_usdt: u64, // USDT balance per maker (in minimum units)
    pub taker_btc: u64,  // BTC balance per taker (in minimum units)
    pub taker_usdt: u64, // USDT balance per taker (in minimum units)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingConfig {
    pub level: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServiceReplicaConfig {
    pub matching: usize,
    pub ledger: usize,
    pub market_data: usize,
}

impl Config {
    pub fn load_from_file(path: &str) -> Result<Self> {
        let content = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        // Validate bus capacity
        if self.bus.capacity == 0 {
            anyhow::bail!("Bus capacity must be greater than 0");
        }

        // Validate symbol config
        if self.symbol.name.is_empty() {
            anyhow::bail!("Symbol name cannot be empty");
        }
        if self.symbol.tick_size == 0 {
            anyhow::bail!("Tick size must be greater than 0");
        }
        if self.symbol.lot_size == 0 {
            anyhow::bail!("Lot size must be greater than 0");
        }
        if self.symbol.init_mid == 0 {
            anyhow::bail!("Initial mid price must be greater than 0");
        }
        if self.symbol.levels_each_side == 0 {
            anyhow::bail!("Levels each side must be greater than 0");
        }

        // Validate test config
        if self.test.total_orders == 0 {
            anyhow::bail!("Total orders must be greater than 0");
        }
        if self.test.taker_accounts == 0 {
            anyhow::bail!("Taker accounts must be greater than 0");
        }
        if self.test.maker_accounts == 0 {
            anyhow::bail!("Maker accounts must be greater than 0");
        }
        if !(0.0..=1.0).contains(&self.test.taker_ratio) {
            anyhow::bail!("Taker ratio must be between 0.0 and 1.0");
        }

        // Validate initial balances
        if self.accounts.initial_balance.maker_btc == 0 {
            anyhow::bail!("Maker BTC balance must be greater than 0");
        }
        if self.accounts.initial_balance.taker_usdt == 0 {
            anyhow::bail!("Taker USDT balance must be greater than 0");
        }

        // Validate service replicas
        if self.service_replicas.matching == 0 {
            anyhow::bail!("Matching engine replicas must be greater than 0");
        }
        if self.service_replicas.ledger == 0 {
            anyhow::bail!("Ledger replicas must be greater than 0");
        }
        if self.service_replicas.market_data == 0 {
            anyhow::bail!("Market data replicas must be greater than 0");
        }

        Ok(())
    }

    // Helper methods for common calculations
    pub fn maker_account_ids(&self) -> Vec<String> {
        (1..=self.test.maker_accounts)
            .map(|i| format!("maker_{}", i))
            .collect()
    }

    pub fn taker_account_ids(&self) -> Vec<String> {
        (1..=self.test.taker_accounts)
            .map(|i| format!("taker_{}", i))
            .collect()
    }

    // Calculate price levels for initial book setup
    pub fn generate_initial_price_levels(&self) -> (Vec<u64>, Vec<u64>) {
        let mid = self.symbol.init_mid;
        let tick = self.symbol.tick_size;
        let levels = self.symbol.levels_each_side;

        let mut bid_prices = Vec::new();
        let mut ask_prices = Vec::new();

        // Generate bid levels (below mid, descending)
        for i in 1..=levels {
            let price = mid.saturating_sub(i as u64 * tick);
            if price > 0 {
                bid_prices.push(price);
            }
        }
        bid_prices.reverse(); // Highest first

        // Generate ask levels (above mid, ascending)
        for i in 1..=levels {
            let price = mid + i as u64 * tick;
            ask_prices.push(price);
        }

        (bid_prices, ask_prices)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bus: BusConfig { capacity: 65536 },
            symbol: SymbolConfig {
                name: "BTCUSDT".to_string(),
                tick_size: 100,
                lot_size: 1000,
                init_mid: 6000000,
                levels_each_side: 50,
            },
            fees: FeesConfig {
                maker_bps: 0,
                taker_bps: 0,
            },
            test: TestConfig {
                seed: 20251029,
                total_orders: 1000,
                taker_accounts: 5,
                maker_accounts: 5,
                taker_ratio: 0.7,
            },
            accounts: AccountsConfig {
                initial_balance: InitialBalanceConfig {
                    maker_btc: 10000000000, // 100.0000 BTC
                    maker_usdt: 1000000,    // 10.00 USDT
                    taker_btc: 0,
                    taker_usdt: 500000000, // 5000.00 USDT
                },
            },
            logging: LoggingConfig {
                level: "info".to_string(),
            },
            service_replicas: ServiceReplicaConfig::default(),
        }
    }
}

impl Default for ServiceReplicaConfig {
    fn default() -> Self {
        Self {
            matching: 1,
            ledger: 1,
            market_data: 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_validation() {
        let mut config = Config::default();
        assert!(config.validate().is_ok());

        // Test invalid bus capacity
        config.bus.capacity = 0;
        assert!(config.validate().is_err());
        config.bus.capacity = 65536;

        // Test invalid taker ratio
        config.test.taker_ratio = 1.5;
        assert!(config.validate().is_err());
        config.test.taker_ratio = 0.7;

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_account_id_generation() {
        let config = Config::default();
        let makers = config.maker_account_ids();
        let takers = config.taker_account_ids();

        assert_eq!(makers.len(), 5);
        assert_eq!(takers.len(), 5);
        assert_eq!(makers[0], "maker_1");
        assert_eq!(takers[0], "taker_1");
    }
}
