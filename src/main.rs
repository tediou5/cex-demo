mod bus;
mod config;
mod services;
mod types;

use anyhow::Result;
use std::fs;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::bus::EventBus;
use crate::config::Config;
use crate::services::{ApiService, Auditor, LedgerService, MarketDataService, MatchingEngine};

#[tokio::main]
async fn main() -> Result<()> {
    // Load configuration
    let config = Config::load_from_file("config.toml").unwrap_or_else(|e| {
        eprintln!("Failed to load config.toml: {}", e);
        eprintln!("Using default configuration");
        Config::default()
    });

    // Initialize logging
    init_logging(&config)?;
    info!("CEX Demo starting with config: {:?}", config);

    // Create logs directory
    create_logs_directory()?;

    // Initialize event bus
    let bus = EventBus::new(config.bus.capacity);
    info!(
        "Event bus initialized with capacity: {}",
        config.bus.capacity
    );

    // Spawn all services
    let services = spawn_services(&bus, config.clone()).await?;

    // Wait for all services to complete
    info!("Waiting for all services to complete...");
    let mut results = Vec::new();

    for (name, handle) in services {
        match handle.await {
            Ok(Ok(())) => {
                info!("Service {} completed successfully", name);
                results.push((name, true));
            }
            Ok(Err(e)) => {
                error!("Service {} failed: {}", name, e);
                results.push((name, false));
            }
            Err(e) => {
                error!("Service {} panicked: {}", name, e);
                results.push((name, false));
            }
        }
    }

    // Check if any service failed
    let failed_services: Vec<_> = results
        .iter()
        .filter(|(_, success)| !success)
        .map(|(name, _)| name.as_str())
        .collect();

    if !failed_services.is_empty() {
        error!("Services failed: {:?}", failed_services);
        return Ok(()); // Still continue to auditor for partial results
    }

    info!("All services completed successfully");

    // Run auditor
    info!("Starting audit process...");
    let auditor = Auditor::new(config.clone());
    match auditor.run_audit().await {
        Ok(audit_result) => {
            info!("Audit completed");
            if audit_result.all_passed() {
                println!("✅ CEX Demo completed successfully - ALL AUDIT CHECKS PASSED");
                println!("📊 Audit summary:");
                audit_result.print_summary();
            } else {
                println!("❌ CEX Demo completed but AUDIT CHECKS FAILED");
                println!("📊 Audit summary:");
                audit_result.print_summary();
                println!("Check logs/audit.txt for detailed audit results");
            }
        }
        Err(e) => {
            error!("Audit failed: {}", e);
            println!("❌ CEX Demo completed but AUDIT FAILED: {}", e);
        }
    }

    info!("CEX Demo finished");
    Ok(())
}

fn init_logging(config: &Config) -> Result<()> {
    let level = match config.logging.level.as_str() {
        "error" => tracing::Level::ERROR,
        "warn" => tracing::Level::WARN,
        "info" => tracing::Level::INFO,
        "debug" => tracing::Level::DEBUG,
        "trace" => tracing::Level::TRACE,
        _ => {
            warn!(
                "Unknown log level '{}', defaulting to 'info'",
                config.logging.level
            );
            tracing::Level::INFO
        }
    };

    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_target(false)
        .with_thread_ids(false)
        .with_file(false)
        .with_line_number(false)
        .init();

    Ok(())
}

fn create_logs_directory() -> Result<()> {
    if !std::path::Path::new("logs").exists() {
        fs::create_dir("logs")?;
        info!("Created logs directory");
    }
    Ok(())
}

async fn spawn_services(
    bus: &EventBus,
    config: Config,
) -> Result<Vec<(String, JoinHandle<Result<()>>)>> {
    let mut handles = Vec::new();

    let matching_replicas = config.service_replicas.matching;
    let ledger_replicas = config.service_replicas.ledger;
    let market_data_replicas = config.service_replicas.market_data;

    // Spawn Matching Engine replicas
    for idx in 0..matching_replicas {
        let receiver = bus.subscribe("ME");
        let publisher = bus.publisher();
        let config = config.clone();
        let log_path = format!("logs/matching.replica{:02}.jsonl", idx + 1);
        let name = format!("MatchingEngine-{}", idx + 1);
        let handle = tokio::spawn(async move {
            let mut engine = MatchingEngine::new(receiver, publisher, config, log_path);
            engine.run().await
        });
        handles.push((name, handle));
    }

    // Spawn Ledger Service replicas
    for idx in 0..ledger_replicas {
        let receiver = bus.subscribe("LED");
        let publisher = bus.publisher();
        let config = config.clone();
        let log_path = format!("logs/ledger.replica{:02}.jsonl", idx + 1);
        let name = format!("LedgerService-{}", idx + 1);
        let handle = tokio::spawn(async move {
            let mut ledger = LedgerService::new(receiver, publisher, config, log_path);
            ledger.run().await
        });
        handles.push((name, handle));
    }

    // Spawn Market Data Service replicas
    for idx in 0..market_data_replicas {
        let receiver = bus.subscribe("MD");
        let publisher = bus.publisher();
        let config = config.clone();
        let log_path = format!("logs/market_data.replica{:02}.jsonl", idx + 1);
        let name = format!("MarketDataService-{}", idx + 1);
        let handle = tokio::spawn(async move {
            let mut market_data = MarketDataService::new(receiver, publisher, config, log_path);
            market_data.run().await
        });
        handles.push((name, handle));
    }

    // Spawn API Service (should start last to ensure others are ready)
    {
        let publisher = bus.publisher();
        let config = config.clone();
        let handle = tokio::spawn(async move {
            // Small delay to ensure other services are listening
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            let mut api = ApiService::new(publisher, config);
            api.run().await
        });
        handles.push(("ApiService".to_string(), handle));
    }

    info!("Spawned {} services", handles.len());
    Ok(handles)
}
