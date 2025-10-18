use crate::pump_amm::{self, AmmPoolData};
use log::{error, info, warn};
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

/// Result from async pool fetch operation
#[derive(Debug, Clone)]
pub struct PoolFetchResult {
    pub pool_id: Pubkey,
    pub mint: Pubkey,
    pub pool_state: Option<AmmPoolData>,
}

/// Non-blocking pool fetcher that retries in background
pub struct AsyncPoolFetcher {
    rpc_client: Arc<RpcClient>,
    result_tx: mpsc::Sender<PoolFetchResult>,
    max_retries: usize,
    retry_delay_ms: u64,
    in_flight: Arc<tokio::sync::RwLock<HashSet<(Pubkey, Pubkey)>>>,
}

impl AsyncPoolFetcher {
    /// Create a new AsyncPoolFetcher
    pub fn new(rpc_client: Arc<RpcClient>, result_tx: mpsc::Sender<PoolFetchResult>) -> Self {
        Self {
            rpc_client,
            result_tx,
            max_retries: 5,
            retry_delay_ms: 250,
            in_flight: Arc::new(tokio::sync::RwLock::new(HashSet::new())),
        }
    }

    /// Create with custom retry settings
    pub fn with_retries(
        rpc_client: Arc<RpcClient>,
        result_tx: mpsc::Sender<PoolFetchResult>,
        max_retries: usize,
        retry_delay_ms: u64,
    ) -> Self {
        Self {
            rpc_client,
            result_tx,
            max_retries,
            retry_delay_ms,
            in_flight: Arc::new(tokio::sync::RwLock::new(HashSet::new())),
        }
    }

    /// Spawn a background task to fetch pool data with retries
    /// Returns true if fetch was spawned, false if already in progress
    pub async fn fetch_pool_async(&self, pool_id: Pubkey, mint: Pubkey) -> bool {
        let key = (pool_id, mint);
        // Check if already fetching this pool
        {
            let mut in_flight = self.in_flight.write().await;
            if in_flight.contains(&key) {
                return false; // Already fetching, skip
            }
            in_flight.insert(key);
        }

        let rpc_client = self.rpc_client.clone();
        let result_tx = self.result_tx.clone();
        let max_retries = self.max_retries;
        let retry_delay_ms = self.retry_delay_ms;

        tokio::spawn(async move {
            let mut pool_state = None;

            for attempt in 0..max_retries {
                match pump_amm::get_amm_pool(&rpc_client, pool_id).await {
                    Ok(state) => {
                        info!(
                            "Successfully fetched pool {} for mint {} (attempt {}/{})",
                            pool_id,
                            mint,
                            attempt + 1,
                            max_retries
                        );
                        pool_state = Some(state);
                        break;
                    }
                    Err(e) => {
                        if attempt < max_retries - 1 {
                            warn!(
                                "Failed to fetch pool {} (attempt {}/{}) with: {}. Retrying in {}ms...",
                                pool_id, attempt + 1, max_retries, e, (retry_delay_ms as usize) * (attempt + 1) ^ 2
                            );
                            tokio::time::sleep(Duration::from_millis(
                                retry_delay_ms * (attempt as u64 + 1) ^ 2,
                            ))
                            .await;
                        } else {
                            error!(
                                "Failed to fetch pool {} after {} attempts with: {}",
                                pool_id, max_retries, e
                            );
                        }
                    }
                }
            }

            // Send result back (even if None, so caller can handle the failure)
            let result = PoolFetchResult {
                pool_id,
                mint,
                pool_state,
            };

            if let Err(e) = result_tx.send(result).await {
                error!(
                    "Failed to send pool fetch result for pool {}: {}",
                    pool_id, e
                );
            }
        });
        true
    }
}
