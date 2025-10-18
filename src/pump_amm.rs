use crate::constants;
use crate::data_structures::{BuyEvent, Pool, SellEvent};
use crate::BuyIx;
use anyhow::Result;
use base64::{engine::general_purpose, prelude::BASE64_STANDARD, Engine as _};
use borsh::BorshDeserialize;
use rust_decimal::Decimal;
use serde_json::Value;
use solana_account_decoder_client_types::{UiAccountEncoding, UiDataSliceConfig};
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::{pubkey, Pubkey};
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::{
    client_error::Error,
    config::{RpcAccountInfoConfig, RpcProgramAccountsConfig},
    filter::{Memcmp, MemcmpEncodedBytes, RpcFilterType},
};
use solana_transaction_status::{
    option_serializer::OptionSerializer, EncodedTransaction, TransactionStatusMeta,
    UiTransactionStatusMeta,
};
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

pub enum EventType {
    Buy(BuyEvent),
    Sell(SellEvent),
}

#[derive(Debug, Clone)]
pub struct AmmPoolData {
    pub base_token_mint: String,
    pub quote_token_mint: String,
}

impl AmmPoolData {
    pub fn get_mint(&self) -> Option<String> {
        let wsol = spl_token::native_mint::id().to_string();
        if self.base_token_mint == wsol {
            Some(self.quote_token_mint.clone())
        } else if self.quote_token_mint == wsol {
            Some(self.base_token_mint.clone())
        } else {
            None
        }
    }
}

#[derive(Debug)]
pub struct AmmTradeEvent {
    pub signature: String,
    pub slot: u64,
    pub amount: u64,
    pub sols: u64,
    pub is_buy: bool,
    pub timestamp: i64,
    pub pool_base_reserves: u64,
    pub pool_sol_reserves: u64,
    pub lp_fee_bp: u64,
    pub prot_fee_bp: u64,
}

#[derive(Debug)]
pub struct AmmTradeDetails {
    pub sol_amount_formatted: Decimal,
    pub token_amount_formatted: Decimal,
    pub pool_base_formatted: Decimal,
    pub pool_quote_formatted: Decimal,
    pub price: Decimal,
}

pub async fn process_amm_trade_event(
    client: &Arc<RpcClient>,
    amm_trade_event: AmmTradeEvent,
) -> Result<()> {
    if let Some(details) = calculate_amm_trade_details(&amm_trade_event) {
        // Skip trades with zero or invalid prices to prevent "low": "0" issues
        if amm_trade_event.amount < 100 {
            warn!(
                "Skipping AMM trade with minimal price for pool {:#?}",
                amm_trade_event
            );
            return Ok(());
        }

        // let pool_clone = amm_trade_event.pool.clone();
        let timestamp = amm_trade_event.timestamp;
        let price = details.price;
        let sol_amount = details.sol_amount_formatted;
        let token_amount = details.token_amount_formatted;
        let is_buy = amm_trade_event.is_buy;
        let client_clone = client.clone();

        info!(
            "Slot: {}  {} ex time= {}  SOL= {:.6}, tokens= {:.2}, price= {:.9}",
            amm_trade_event.slot,
            if amm_trade_event.is_buy {
                "🟢"
            } else {
                "🔴"
            },
            // Convert timestamp to readable format
            chrono::DateTime::from_timestamp(amm_trade_event.timestamp, 0)
                .map(|dt| dt
                    .with_timezone(&chrono::Local)
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string())
                .unwrap_or_else(|| "Invalid timestamp".to_string()),
            details.sol_amount_formatted,
            details.token_amount_formatted,
            details.price,
        );
    } else {
        info!("🟡 AMM Trade detected: {:#?}", amm_trade_event);
    }

    Ok(())
}

pub fn parse_amm_trade_event(
    meta: Option<TransactionStatusMeta>,
    signature: &str,
    slot: u64,
) -> Option<Vec<EventType>> {
    // Check if logs contain AMM Buy/Sell instructions
    let logs: Vec<String> = if let Some(meta_data) = meta {
        let log_messages = if let Some(log_messages) = meta_data.log_messages {
            log_messages
        } else {
            Vec::new()
        };
        log_messages
    } else {
        Vec::new()
    };
    let mut logs = &logs[..];

    if logs.is_empty() {
        debug!("log is empty");
        return None;
    }

    let has_amm_program = logs
        .iter()
        .any(|log| log.contains(&format!("Program {} invoke", constants::PUMP_AMM_PROGRAM)));
    // Check for program data
    let has_program_data = logs.iter().any(|log| log.starts_with("Program data: "));
    // Check for failed instructions
    let has_failed_instruction = logs.iter().any(|log| log.contains("failed"));

    if has_failed_instruction {
        debug!("Transaction contains failed instruction, ignoring");
        return None; // Ignore transactions with failed instructions
    }
    // Check if logs contain Buy/Sell instructions
    let has_transaction = logs.iter().any(|log| {
        log.contains("Program log: Instruction: Buy")
            || log.contains("Program log: Instruction: Sell")
    });

    if !has_amm_program {
        debug!("Missing AMM program in logs");
        return None;
    }

    if !has_program_data {
        debug!("Missing program data in logs");
        return None;
    }

    if !has_transaction {
        debug!("Missing Buy/Sell instruction in logs");
        return None;
    }

    let mut events = vec![];
    let mut is_buy = false;

    // Extract and parse program data - look for any program data in AMM context
    for log in logs {
        if log.starts_with("Program data: ") {
            if let Some(data_str) = log.strip_prefix("Program data: ") {
                debug!(
                    "Found program data: {}",
                    &data_str[..std::cmp::min(100, data_str.len())]
                );
                if let Some(trade_data) = decode_and_parse_amm_program_data(data_str) {
                    events.push(trade_data);
                }
            }
        }
    }

    Some(events)
}

pub fn decode_and_parse_amm_program_data(program_data: &str) -> Option<EventType> {
    // Decode base64 data
    let decoded = general_purpose::STANDARD.decode(program_data).ok()?;
    debug!("Decoded AMM program data length: {}", decoded.len());

    if decoded.len() < 200 {
        return None;
    }

    // Skip first 8 bytes of event identifier
    let disc = &decoded[..8];

    let event: Option<EventType> = if disc == constants::PUMPSWAP_BUY_EVENT.as_ref() {
        Some(EventType::Buy(
            BorshDeserialize::deserialize(&mut &decoded[8..]).unwrap(),
        ))
    } else if disc == constants::PUMPSWAP_SELL_EVENT.as_ref() {
        Some(EventType::Sell(
            BorshDeserialize::deserialize(&mut &decoded[8..]).unwrap(),
        ))
    } else {
        None
    };
    event
}

pub fn calculate_amm_trade_details(amm_trade_event: &AmmTradeEvent) -> Option<AmmTradeDetails> {
    // Use Decimal for precise calculations
    let sol_divisor = Decimal::new(1_000_000_000, 0); // 10^9 for SOL
    let token_divisor = Decimal::new(1_000_000, 0); // 10^6 for tokens

    let token_amount_formatted = Decimal::from(amm_trade_event.amount) / token_divisor;
    let sol_amount_formatted = Decimal::from(amm_trade_event.sols) / sol_divisor;
    let pool_base_formatted = Decimal::from(amm_trade_event.pool_base_reserves) / token_divisor;
    let pool_quote_formatted = Decimal::from(amm_trade_event.pool_sol_reserves) / sol_divisor;
    // let lp_fee_formatted = Decimal::from(amm_trade_event.lp_fee) / sol_divisor;
    // let protocol_fee_formatted = Decimal::from(amm_trade_event.protocol_fee) / sol_divisor;
    // let creator_fee_formatted = Decimal::from(amm_trade_event.coin_creator_fee) / sol_divisor;

    // Calculate price (SOL per token)
    let price = if !token_amount_formatted.is_zero() {
        sol_amount_formatted / token_amount_formatted
    } else {
        Decimal::ZERO
    };

    Some(AmmTradeDetails {
        sol_amount_formatted,
        token_amount_formatted,
        pool_base_formatted,
        pool_quote_formatted,
        price,
    })
}

pub fn contains_amm_instruction(response: &Value) -> bool {
    if let Some(logs) = response
        .get("params")
        .and_then(|p| p.get("result"))
        .and_then(|r| r.get("value"))
        .and_then(|v| v.get("logs"))
        .and_then(|l| l.as_array())
    {
        let has_amm_program = logs.iter().any(|log| {
            if let Some(log_str) = log.as_str() {
                log_str.contains(&format!("Program {} invoke", constants::PUMP_AMM_PROGRAM))
            } else {
                false
            }
        });

        let has_instruction = logs.iter().any(|log| {
            if let Some(log_str) = log.as_str() {
                log_str.contains("Program log: Instruction: Buy")
                    || log_str.contains("Program log: Instruction: Sell")
            } else {
                false
            }
        });

        debug!(
            "contains_amm_instruction check - has_amm_program: {}, has_instruction: {}",
            has_amm_program, has_instruction
        );

        return has_amm_program && has_instruction;
    }
    debug!("contains_amm_instruction - no logs found");
    false
}

pub async fn get_amm_pool(client: &Arc<RpcClient>, pool: Pubkey) -> anyhow::Result<AmmPoolData> {
    let data = client.get_account_data(&pool).await?;

    if data.len() < 200 {
        return Err(anyhow::anyhow!("Pool data too short: {} bytes", data.len()));
    }

    let mut pos = 0;

    // Skip discriminator (8 bytes)
    pos += 8;

    // Skip some bytes
    pos += 35;

    // Read base token mint (32 bytes)
    let base_token_mint = bs58::encode(&data[pos..pos + 32]).into_string();
    pos += 32;

    // Read quote token mint (32 bytes)
    let quote_token_mint = bs58::encode(&data[pos..pos + 32]).into_string();
    info!(
        "RPC call. Base: {}  Quote: {}",
        base_token_mint, quote_token_mint
    );
    Ok(AmmPoolData {
        base_token_mint,
        quote_token_mint,
    })
}
