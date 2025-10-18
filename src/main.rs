// ---------- modules ----------
mod constants;
mod data_structures;
mod db;
mod monitor;
mod pool_fetcher;
mod pump_amm;
mod redis_set_monitor;
mod redis_utils;

// ---------- uses: std ----------
use std::cmp::min;
use std::collections::{HashMap, HashSet};
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

// ---------- uses: external crates ----------
use borsh::{BorshDeserialize, BorshSerialize};
use chrono::Utc;
use futures_util::TryFutureExt;
use log::{debug, error, info, log_enabled, warn, Level};
use redis::{AsyncCommands, Client, Connection};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use solana_pubkey::{pubkey, Pubkey};
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_stream_sdk::{CommitmentLevel, ShredstreamClient};
use tokio::sync::mpsc;
use tokio::time;

use redis_utils::{OrderType, PriceUpdateEnum};

#[derive(Debug, Clone, Copy, PartialEq, Eq, BorshSerialize, BorshDeserialize)]
pub struct BuyIx {
    pub base_amount_out: u64,
    pub max_quote_amount_in: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, BorshSerialize, BorshDeserialize)]
pub struct SellIx {
    pub base_amount_in: u64,
    pub min_quote_amount_out: u64,
}

#[derive(Debug)]
pub struct RedisStreamMessage {
    stream_key: String,
    price_update: redis_utils::PriceUpdateEnum,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    env_logger::init();

    let (pubsub_tx, mut pubsub_rx) = mpsc::channel::<RedisStreamMessage>(1000);
    let (storage_tx, mut storage_rx) = mpsc::channel::<RedisStreamMessage>(5000);

    tokio::spawn(async move {
        let redis_client =
            redis::Client::open("redis://127.0.0.1/").expect("Failed to create Redis client");
        let mut conn = redis_client
            .get_multiplexed_tokio_connection()
            .await
            .expect("Failed to connect to Redis");

        while let Some(msg) = pubsub_rx.recv().await {
            match serde_json::to_string(&msg.price_update) {
                Ok(json_str) => {
                    if let Err(e) = conn
                        .publish::<&str, &str, ()>(&msg.stream_key, &json_str)
                        .await
                    {
                        error!("Failed to publish to Redis: {}", e);
                    }

                    let _ = storage_tx.try_send(msg);
                }
                Err(e) => {
                    error!("Failed to serialize price update: {}", e);
                }
            }
        }
    });

    tokio::spawn(async move {
        let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");

        let db_pool = db::create_pool(&database_url).expect("Failed to create database pool");

        info!("Database connection pool created successfully");

        while let Some(msg) = storage_rx.recv().await {
            if let Err(e) = store_trading_data(&db_pool, &msg).await {
                error!("Failed to store trading data: {}", e);
            }
        }
    });

    let rpc_endpoint = &env::var("SOLANA_RPC_ENDPOINT").expect("SOLANA_RPC_ENDPOINT not set");
    let rpc_client = Arc::new(RpcClient::new(rpc_endpoint.to_string()));

    loop {
        let grpc_endpoint =
            env::var("GRPC_ENDPOINT").expect("GRPC_ENDPOINT environment variable is required");
        let x_token = env::var("X_TOKEN").ok();
        let mut ray_grpc = monitor::PumpYellowstoneGrpc::new(
            grpc_endpoint,
            x_token,
            rpc_client.clone(),
            pubsub_tx.clone(),
        )
        .with_redis_monitoring(
            "redis://127.0.0.1/",
            "PUMP_MINTS_STREAM".to_string(),
            "PUMP_MINTS".to_string(),
            100,
        )
        .await?;

        let client = match ray_grpc.connect().await {
            Ok(c) => c,
            Err(e) => {
                error!("grpc connect() failed: {}", e);
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if let Err(e) = ray_grpc.subscribe_multi_tokens(client).await {
            error!("Stream error: {}", e)
        }
        error!("Disconnected, retrying in 1 sec ...");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn store_trading_data(
    pool: &db::DbPool,
    msg: &RedisStreamMessage,
) -> Result<(), Box<dyn std::error::Error>> {
    let storage_timestamp = chrono::Utc::now();

    // Get database connection from pool
    let client = pool.get().await?;

    // Generate stream_id (mint + timestamp in milliseconds)
    let stream_id = format!(
        "{}-{}",
        msg.stream_key,
        storage_timestamp.timestamp_millis()
    );

    // Extract data based on DEX type
    match &msg.price_update {
        redis_utils::PriceUpdateEnum::PumpPriceUpdate(pump) => {
            let event_timestamp = chrono::DateTime::from_timestamp(pump.timestamp as i64, 0)
                .unwrap_or(storage_timestamp);

            client.execute(
                "INSERT INTO trades (
                    stream_id, storage_timestamp, mint, dex, source, pool_id, slot,
                    event_timestamp, signature, user_address, blockhash, order_type,
                    sol, amount, pool_base_reserves, pool_sol_reserves,
                    lp_fee_bp, prot_fee_bp, coin_creator_fee_bp
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
                ON CONFLICT (stream_id, event_timestamp) DO NOTHING",
                &[
                    &stream_id,
                    &storage_timestamp,
                    &msg.stream_key,
                    &"PumpPriceUpdate",
                    &pump.source,
                    &pump.pool_id,
                    &(pump.slot as i64),
                    &event_timestamp,
                    &pump.signature,
                    &pump.user,
                    &pump.blockhash,
                    &pump.order_type.to_str(),
                    &pump.sol,
                    &pump.amount,
                    &(pump.pool_base_reserves as i64),
                    &(pump.pool_sol_reserves as i64),
                    &(pump.lp_fee_bp as i64),
                    &(pump.prot_fee_bp as i64),
                    &(pump.coin_creator_fee_bp as i64),
                ],
            ).await?;
        }
        redis_utils::PriceUpdateEnum::RaydiumPriceUpdate(raydium) => {
            let event_timestamp = chrono::DateTime::from_timestamp(raydium.timestamp as i64, 0)
                .unwrap_or(storage_timestamp);

            client.execute(
                "INSERT INTO trades (
                    stream_id, storage_timestamp, mint, dex, source, pool_id, slot,
                    event_timestamp, signature, blockhash, order_type,
                    wsol, amount, vault_wsol_before, vault_amount_before,
                    wsol_transfer_fee, amount_transfer_fee
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
                ON CONFLICT (stream_id, event_timestamp) DO NOTHING",
                &[
                    &stream_id,
                    &storage_timestamp,
                    &msg.stream_key,
                    &"RaydiumPriceUpdate",
                    &raydium.source,
                    &raydium.pool_id,
                    &(raydium.slot as i64),
                    &event_timestamp,
                    &raydium.signature,
                    &raydium.blockhash,
                    &raydium.order_type.to_str(),
                    &raydium.wsol,
                    &raydium.amount,
                    &(raydium.vault_wsol_before as i64),
                    &(raydium.vault_amount_before as i64),
                    &(raydium.wsol_transfer_fee as i64),
                    &(raydium.amount_transfer_fee as i64),
                ],
            ).await?;
        }
    }

    debug!("Stored trading data to PostgreSQL: mint={}", msg.stream_key);
    Ok(())
}
