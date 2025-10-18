use anyhow::{Context, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum OrderType {
    Buy,
    Sell,
}

impl OrderType {
    pub fn to_str(&self) -> &str {
        match self {
            OrderType::Buy => "buy",
            OrderType::Sell => "sell",
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "DEX")]
pub enum PriceUpdateEnum {
    PumpPriceUpdate(PumpPriceUpdate),
    RaydiumPriceUpdate(RaydiumPriceUpdate),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PumpPriceUpdate {
    pub source: String,
    pub pool_id: String,
    pub slot: u64,
    pub timestamp: u64,
    pub signature: String,
    pub user: String,
    pub blockhash: String,
    pub order_type: OrderType,
    pub sol: f64,
    pub amount: f64,
    pub pool_base_reserves: u64,
    pub pool_sol_reserves: u64,
    pub lp_fee_bp: u64,
    pub prot_fee_bp: u64,
    pub coin_creator_fee_bp: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RaydiumPriceUpdate {
    pub source: String,
    pub pool_id: String,
    pub slot: u64,
    pub timestamp: u64,
    pub signature: String,
    pub blockhash: String,
    pub order_type: OrderType,
    pub wsol: f64,
    pub amount: f64,
    pub vault_wsol_before: u64,
    pub vault_amount_before: u64,
    pub wsol_transfer_fee: u64,
    pub amount_transfer_fee: u64,
}
