use crate::pool_fetcher::{AsyncPoolFetcher, PoolFetchResult};
use crate::{constants, pump_amm, redis_set_monitor, redis_utils, RedisStreamMessage};
use backoff::future::retry;
use backoff::ExponentialBackoff;
use redis_set_monitor::{RedisStreamsMonitor, SetChangeEvent};
use redis_utils::OrderType;
use solana_pubkey::pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use std::ops::Deref;
use std::str::FromStr;
use std::sync::mpsc::Receiver;
use std::sync::{mpsc, Arc, Mutex};
use tokio::sync::mpsc::Sender;
use tokio::sync::{broadcast, RwLock};
use tracing::event;
use {
    base64::{engine::general_purpose::STANDARD, Engine as _},
    chrono::{DateTime, Utc},
    futures::{
        sink::SinkExt,
        stream::{self, StreamExt},
    },
    log::{debug, error, info, warn},
    serde::Serialize,
    solana_account_decoder_client_types::token::UiTokenAmount,
    solana_sdk::{
        hash::Hash,
        instruction::{AccountMeta, CompiledInstruction, Instruction},
        message::{
            v0::{LoadedAddresses, Message, MessageAddressTableLookup},
            MessageHeader, VersionedMessage,
        },
        pubkey::Pubkey,
        signature::Signature,
        transaction::VersionedTransaction,
        transaction_context::TransactionReturnData,
    },
    solana_transaction_status::{
        ConfirmedTransactionWithStatusMeta, InnerInstruction, InnerInstructions, Reward,
        RewardType, TransactionStatusMeta, TransactionTokenBalance, TransactionWithStatusMeta,
        VersionedTransactionWithStatusMeta,
    },
    std::{
        collections::{HashMap, HashSet},
        env,
        time::{Duration, SystemTime, UNIX_EPOCH},
    },
    tonic::transport::channel::ClientTlsConfig,
    yellowstone_grpc_client::{GeyserGrpcClient, Interceptor},
    yellowstone_grpc_proto::{
        geyser::SubscribeRequestFilterTransactions,
        prelude::{
            subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest, SubscribeRequestPing,
        },
    },
};

type TxnFilterMap = HashMap<String, SubscribeRequestFilterTransactions>;

pub struct PumpYellowstoneGrpc {
    endpoint: String,
    x_token: Option<String>,
    current_tokens: Arc<RwLock<HashSet<String>>>,
    rpc_client: Arc<RpcClient>,
    pool_cache: HashMap<Pubkey, HashSet<Pubkey>>,
    redis_tx: Sender<RedisStreamMessage>,
    redis_monitor: Option<Arc<RedisStreamsMonitor>>,
    event_receiver: Option<broadcast::Receiver<SetChangeEvent>>,
    pool_result_tx: tokio::sync::mpsc::Sender<PoolFetchResult>,
    pool_result_rx: tokio::sync::mpsc::Receiver<PoolFetchResult>,
}

impl PumpYellowstoneGrpc {
    pub fn new(
        endpoint: String,
        x_token: Option<String>,
        rpc_client: Arc<RpcClient>,
        redis_tx: Sender<RedisStreamMessage>,
    ) -> Self {
        let (pool_result_tx, pool_result_rx) = tokio::sync::mpsc::channel(100);
        Self {
            endpoint,
            x_token,
            current_tokens: Arc::new(RwLock::new(HashSet::new())),
            rpc_client,
            pool_cache: HashMap::new(),
            redis_tx,
            redis_monitor: None,
            event_receiver: None,
            pool_result_tx,
            pool_result_rx,
        }
    }

    pub async fn with_redis_monitoring(
        mut self,
        redis_url: &str,
        stream_key: String,
        set_key: String,
        channel_capacity: usize,
    ) -> anyhow::Result<Self> {
        let redis_monitor = Arc::new(
            RedisStreamsMonitor::new(redis_url, stream_key, set_key, channel_capacity)
                .await
                .unwrap(),
        );
        let mut event_receiver = redis_monitor.subscribe();
        self.redis_monitor = Some(redis_monitor);
        self.event_receiver = Some(event_receiver);
        Ok(self)
    }

    pub async fn connect(&self) -> anyhow::Result<GeyserGrpcClient<impl Interceptor>> {
        GeyserGrpcClient::build_from_shared(self.endpoint.clone())?
            .x_token(self.x_token.clone())?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(10))
            .tls_config(ClientTlsConfig::new().with_native_roots())?
            .buffer_size(Some(65536))
            .initial_stream_window_size(Some(4194304))
            .initial_connection_window_size(Some(5242880))
            .max_decoding_message_size(8 * 1024 * 1024 * 1024)
            .keep_alive_timeout(Duration::from_secs(10))
            .keep_alive_while_idle(true) //https://github.com/blockworks-foundation/geyser-grpc-connector/blob/main/src/yellowstone_grpc_util.rs
            .connect()
            .await
            .map_err(Into::into)
    }

    pub async fn make_subscribe_request(&self) -> anyhow::Result<SubscribeRequest> {
        let mints = self.current_tokens.read().await.iter().cloned().collect();
        let mut transactions: TxnFilterMap = HashMap::new();
        transactions.insert(
            "client".to_owned(),
            SubscribeRequestFilterTransactions {
                vote: Some(false),
                failed: Some(false),
                account_include: mints,
                account_exclude: vec![],
                account_required: vec![constants::PUMP_AMM_PROGRAM.to_string()],
                signature: None,
            },
        );
        Ok(SubscribeRequest {
            accounts: HashMap::default(),
            slots: HashMap::default(),
            transactions,
            transactions_status: HashMap::default(),
            blocks: HashMap::default(),
            blocks_meta: HashMap::default(),
            entry: HashMap::default(),
            commitment: Some(CommitmentLevel::Processed as i32),
            accounts_data_slice: Vec::default(),
            ping: None,
            from_slot: None,
        })
    }

    pub async fn subscribe_multi_tokens(
        &mut self,
        mut client: GeyserGrpcClient<impl Interceptor>,
    ) -> anyhow::Result<(), backoff::Error<anyhow::Error>> {
        let redis_monitor = Arc::clone(&self.redis_monitor.as_ref().unwrap());
        tokio::spawn(async move { redis_monitor.run().await });
        let init_set = self.redis_monitor.as_ref().unwrap().get_current_set().await;
        *self.current_tokens.write().await = init_set;

        let pool_fetcher =
            AsyncPoolFetcher::new(self.rpc_client.clone(), self.pool_result_tx.clone());

        let request = self.make_subscribe_request().await?;
        let (mut subscribe_tx, mut stream) = client
            .subscribe_with_request(Some(request))
            .await
            .map_err(|e| backoff::Error::transient(anyhow::Error::from(e)))?;
        info!("stream opened");

        loop {
            tokio::select! {
                    Ok(event) = self.event_receiver.as_mut().unwrap().recv() => {
                        match event {
                            SetChangeEvent::TokenAdded(token) => {
                                let start = std::time::Instant::now();
                                let added =  {
                                    let mut tokens = self.current_tokens.write().await;
                                    tokens.insert(token.clone())
                                };
                                if added {
                                    info!("Token {} added", token);

                                    let before_request = std::time::Instant::now();
                                    let request = self.make_subscribe_request().await?;
                                    // info!("[TIMING] make_subscribe_request took: {:?}", before_request.elapsed());

                                    let before_send = std::time::Instant::now();
                                    subscribe_tx.send(request).await.unwrap();
                                    // info!("[TIMING] subscribe_tx.send took: {:?}", before_send.elapsed());

                                    // info!("[TIMING] Total TokenAdded handling: {:?}", start.elapsed());
                                }
                            }
                            SetChangeEvent::TokenRemoved(token) => {
                                let removed =  {
                                    let mut tokens = self.current_tokens.write().await;
                                    tokens.remove(&token)
                                };
                                if removed {
                                    info!("Token {token} removed");
                                    let request = self.make_subscribe_request().await?;
                                    subscribe_tx.send(request);
                                }
                            }
                            SetChangeEvent::BulkUpdate {added, removed} => {
                                warn!("BulkUpdate has not been implemented")
                            }
                        }

                    }

                Some(result) = self.pool_result_rx.recv() => {
                    if let Some(pool_state) = result.pool_state {
                        let mint_str = result.mint.to_string();

                        // Check if this pool matches what we're looking for
                        if (pool_state.base_token_mint == mint_str
                            && pool_state.quote_token_mint == constants::WSOL.to_string())
                            || (pool_state.base_token_mint == constants::WSOL.to_string()
                            && pool_state.quote_token_mint == mint_str) {

                            // Cache the pool
                            self.pool_cache
                                .entry(result.mint)
                                .or_default()
                                .insert(result.pool_id);

                            info!(
                                "Pool {} validated and cached for mint {}",
                                result.pool_id, mint_str
                            );
                        } else {
                            info!(
                                "Pool {} mints don't match. Found: {} and {}, Expected: {}",
                                result.pool_id,
                                pool_state.base_token_mint,
                                pool_state.quote_token_mint,
                                mint_str
                            );
                        }
                    } else {
                        warn!("Failed to fetch pool {} for mint {} after retries", result.pool_id, result.mint);
                    }
                }

                Some(message) = stream.next() => {
                    match message {
                        Ok(msg) => match msg.update_oneof {
                            Some(UpdateOneof::Transaction(update)) => {
                                let slot = update.slot;
                                let block_utc = Utc::now();
                                let block_time = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .expect("Time went backwards")
                                    .as_secs() as i64;
                                let update: Option<
                                    yellowstone_grpc_proto::prelude::SubscribeUpdateTransactionInfo,
                                > = update.transaction;
                                if let Some(txn) = update {
                                    let raw_signature = txn.signature.clone();
                                    let raw_transaction = txn.transaction.expect("transaction empty");
                                    let raw_message = raw_transaction.message.expect("message empty").clone();
                                    let header = raw_message.header.expect("header empty");
                                    let meta = txn.meta.expect("Meta empty");

                                    if raw_signature.len() != 64 {
                                        panic!("Signature must be exactly 64 bytes");
                                    }

                                    let raw_signature_array: [u8; 64] = raw_signature.clone().try_into().expect("Failed to convert to [u8; 64]");
                                    let signature = Signature::from(raw_signature_array);
                                    let recent_blockhash = Hash::new_from_array(raw_message
                                        .recent_blockhash
                                        .clone()
                                        .try_into()
                                        .expect("Failed to convert Vec<u8> to [u8; 32]"));
                                    let confirmed_txn_with_meta = ConfirmedTransactionWithStatusMeta {
                                        slot,
                                        tx_with_meta: TransactionWithStatusMeta::Complete(
                                            VersionedTransactionWithStatusMeta {
                                                transaction: VersionedTransaction {
                                                    signatures: vec![signature],
                                                    message: VersionedMessage::V0(
                                                        Message {
                                                            header: MessageHeader {
                                                                num_required_signatures: header.num_required_signatures as u8,
                                                                num_readonly_signed_accounts: header.num_readonly_signed_accounts as u8,
                                                                num_readonly_unsigned_accounts: header.num_readonly_unsigned_accounts as u8,
                                                            },
                                                            account_keys: raw_message
                                                                .account_keys
                                                                .iter()
                                                                .map(|k: &Vec<u8>| {
                                                                    k.clone()
                                                                        .try_into()
                                                                        .expect("Failed to convert Vec<u8> to [u8; 32]")
                                                                })
                                                                .collect(),
                                                            recent_blockhash,
                                                            instructions: raw_message
                                                                .instructions
                                                                .iter()
                                                                .map(|ix| CompiledInstruction {
                                                                    program_id_index: ix.program_id_index as u8,
                                                                    accounts: ix.accounts.clone(),
                                                                    data: ix.data.clone(),
                                                                })
                                                                .collect(),
                                                            address_table_lookups:
                                                            raw_message
                                                                .address_table_lookups
                                                                .iter()
                                                                .map(|l| MessageAddressTableLookup {
                                                                    account_key: Pubkey::new_from_array(l.account_key.clone().try_into().expect("Failed to convert Vec<u8> to [u8; 32]")),
                                                                    writable_indexes: l.writable_indexes.clone(),
                                                                    readonly_indexes: l.readonly_indexes.clone(),
                                                                })
                                                                .collect(),
                                                        }
                                                    ),
                                                },
                                                meta: TransactionStatusMeta {
                                                    status: Result::Ok(()),
                                                    fee: meta.fee,
                                                    pre_balances: meta.pre_balances.clone(),
                                                    post_balances: meta.post_balances.clone(),
                                                    inner_instructions: Some(
                                                        meta.inner_instructions.iter().map(|f| {
                                                            InnerInstructions {
                                                                index: f.index as u8,
                                                                instructions: f.instructions.iter().map(|v| {
                                                                    InnerInstruction {
                                                                        instruction: CompiledInstruction {
                                                                            program_id_index: v.program_id_index as u8,
                                                                            accounts: v.accounts.clone(),
                                                                            data: v.data.clone(),
                                                                        },
                                                                        stack_height: Some(v.stack_height.unwrap()),
                                                                    }
                                                                }).collect(),
                                                            }
                                                        }).collect()
                                                    ),
                                                    log_messages: Some(
                                                        meta.log_messages
                                                            .iter()
                                                            .map(|f| f.clone())
                                                            .collect::<Vec<String>>(),
                                                    ),
                                                    pre_token_balances: Some(meta.pre_token_balances
                                                        .iter()
                                                        .map(|tb| TransactionTokenBalance {
                                                            account_index: tb.account_index as u8,
                                                            mint: tb.mint.clone(),
                                                            ui_token_amount: UiTokenAmount {
                                                                ui_amount: {
                                                                    let ui_token_amount = tb.ui_token_amount.clone().unwrap_or_default();
                                                                    if ui_token_amount.ui_amount == 0.0 {
                                                                        None
                                                                    } else {
                                                                        Some(ui_token_amount.ui_amount)
                                                                    }
                                                                },
                                                                decimals: tb
                                                                    .ui_token_amount
                                                                    .clone()
                                                                    .unwrap_or_default()
                                                                    .decimals
                                                                    as u8,
                                                                amount: tb
                                                                    .ui_token_amount
                                                                    .clone()
                                                                    .unwrap_or_default()
                                                                    .amount,
                                                                ui_amount_string: tb
                                                                    .ui_token_amount
                                                                    .clone()
                                                                    .unwrap_or_default()
                                                                    .ui_amount_string,
                                                            },

                                                            owner: tb.clone().owner,
                                                            program_id:
                                                            tb.clone().program_id,

                                                        })
                                                        .collect()),
                                                    post_token_balances: Some(meta.post_token_balances
                                                                                  .iter()
                                                                                  .map(|tb| TransactionTokenBalance {
                                                                                      account_index: tb.account_index as u8,
                                                                                      mint: tb.mint.clone(),
                                                                                      ui_token_amount: UiTokenAmount {
                                                                                          ui_amount: {
                                                                                              let ui_token_amount = tb.ui_token_amount.clone().unwrap_or_default();
                                                                                              if ui_token_amount.ui_amount == 0.0 {
                                                                                                  None
                                                                                              } else {
                                                                                                  Some(ui_token_amount.ui_amount)
                                                                                              }
                                                                                          },
                                                                                          decimals: tb
                                                                                              .ui_token_amount
                                                                                              .clone()
                                                                                              .unwrap_or_default()
                                                                                              .decimals
                                                                                              as u8,
                                                                                          amount: tb
                                                                                              .ui_token_amount
                                                                                              .clone()
                                                                                              .unwrap_or_default()
                                                                                              .amount,
                                                                                          ui_amount_string: tb
                                                                                              .ui_token_amount
                                                                                              .clone()
                                                                                              .unwrap_or_default()
                                                                                              .ui_amount_string,
                                                                                      },

                                                                                      owner: tb.clone().owner,
                                                                                      program_id:
                                                                                      tb.clone().program_id,

                                                                                  })
                                                                                  .collect(), ),
                                                    rewards: Some(
                                                        meta.rewards
                                                            .iter()
                                                            .map(|r| Reward {
                                                                pubkey: r.clone().pubkey,
                                                                lamports: r.lamports,
                                                                post_balance: r.post_balance,
                                                                reward_type: match r.reward_type {
                                                                    0 => Some(RewardType::Fee),
                                                                    1 => Some(RewardType::Rent),
                                                                    2 => Some(RewardType::Staking),
                                                                    3 => Some(RewardType::Voting),
                                                                    _ => None,
                                                                },
                                                                commission: Some(unsafe {
                                                                    r.clone().commission.as_bytes_mut()[0]
                                                                }),
                                                            })
                                                            .collect::<Vec<_>>(),
                                                    ),
                                                    loaded_addresses: LoadedAddresses {
                                                        writable: meta
                                                            .loaded_writable_addresses
                                                            .iter()
                                                            .map(|addr| Pubkey::new_from_array(addr.clone().try_into().expect("Failed to convert Vec<u8> to [u8; 32]")))
                                                            .collect(),
                                                        readonly: meta
                                                            .loaded_readonly_addresses
                                                            .iter()
                                                            .map(|addr| Pubkey::new_from_array(addr.clone().try_into().expect("Failed to convert Vec<u8> to [u8; 32]")))
                                                            .collect(),
                                                    },
                                                    return_data: meta.return_data.as_ref().map(|return_data| TransactionReturnData {
                                                        program_id: Pubkey::new_from_array(
                                                            return_data.program_id.clone().try_into().expect("Failed to convert Vec<u8> to [u8; 32]")
                                                        ),
                                                        data: return_data.data.clone(),
                                                    }),
                                                    compute_units_consumed: Some(meta.compute_units_consumed.unwrap()),
                                                    cost_units: None,
                                                },
                                            }
                                        ),
                                        block_time: Some(block_time),
                                    };
                                    let tx_meta = match &confirmed_txn_with_meta.tx_with_meta {
                                        TransactionWithStatusMeta::Complete(v_meta) => Some(v_meta.meta.clone()),
                                        _ => None
                                    };
                                    let swap_events = match pump_amm::parse_amm_trade_event(tx_meta.clone(), &signature.to_string(), slot) {
                                        Some(vec_event) => vec_event,
                                        _ => {
                                            debug!("[TIMING] Failed to parse AMM trade event for slot {}", slot);
                                            continue;
                                        }
                                    };


                                    if (swap_events).len() !=1 {
                                        continue;
                                    }

                                    let event = swap_events.first().unwrap();
                                    let (pool_id, order) = match  event {
                                            pump_amm::EventType::Buy(buy) => (buy.pool, OrderType::Buy),
                                            pump_amm::EventType::Sell(sell) => (sell.pool, OrderType::Sell)
                                            };

                                    let prepost_meta = &tx_meta.unwrap();
                                    let mints: Vec<String> = self.current_tokens.read().await.clone().into_iter().collect();
                                        let mut pre_state: Vec<_> = prepost_meta
                                            .pre_token_balances
                                            .as_ref()
                                            .unwrap() //_or(&Vec::new())
                                            .iter()
                                            .filter(|tb| tb.owner == pool_id.to_string())
                                            .filter(|tb| tb.mint != constants::WSOL.to_string())
                                            .collect();
                                        if pre_state.is_empty() { continue; }
                                        let mint_str = pre_state.pop().unwrap().mint.clone();
                                        if !mints.contains(&mint_str) {
                                            continue;
                                        }
                                        let mint: Pubkey = Pubkey::from_str(&mint_str).unwrap();
                                        let price_update = match event {
                                            pump_amm::EventType::Buy(buy) => {
                                                redis_utils::PumpPriceUpdate {
                                                        source: "grpc".to_string(),
                                                        pool_id: pool_id.to_string(),
                                                        slot: slot,
                                                        timestamp: buy.timestamp as u64,
                                                        signature: signature.to_string(),
                                                        user: buy.user.to_string(),
                                                        blockhash: recent_blockhash.to_string(),
                                                        order_type: OrderType::Buy,
                                                        sol: (buy.quote_amount_in as f64) / 1_000_000_000.0,
                                                        amount: (buy.base_amount_out as f64) / 1_000_000.0,
                                                        pool_base_reserves: buy.pool_base_token_reserves,
                                                        pool_sol_reserves: buy.pool_quote_token_reserves,
                                                        lp_fee_bp: buy.lp_fee_basis_points,
                                                        prot_fee_bp: buy.protocol_fee_basis_points,
                                                        coin_creator_fee_bp: buy.coin_creator_fee_basis_points,
                                                    }
                                            },
                                            pump_amm::EventType::Sell(sell) => {
                                                redis_utils::PumpPriceUpdate {
                                                        source: "grpc".to_string(),
                                                        pool_id: pool_id.to_string(),
                                                        slot: slot,
                                                        timestamp: sell.timestamp as u64,
                                                        signature: signature.to_string(),
                                                        user: sell.user.to_string(),
                                                        blockhash: recent_blockhash.to_string(),
                                                        order_type: OrderType::Sell,
                                                        sol: (sell.quote_amount_out as f64) / 1_000_000_000.0,
                                                        amount: (sell.base_amount_in as f64) / 1_000_000.0,
                                                        pool_base_reserves: sell.pool_base_token_reserves,
                                                        pool_sol_reserves: sell.pool_quote_token_reserves,
                                                        lp_fee_bp: sell.lp_fee_basis_points,
                                                        prot_fee_bp: sell.protocol_fee_basis_points,
                                                        coin_creator_fee_bp: sell.coin_creator_fee_basis_points,
                                                    }
                                                }
                                            };

                                            let tx_latency_sec = block_time - (price_update.timestamp as i64);

                                            self.redis_tx.send(RedisStreamMessage {
                                                stream_key: mint_str.to_string(),
                                                price_update: redis_utils::PriceUpdateEnum::PumpPriceUpdate(price_update.clone()),
                                            }
                                            ).await.map_err(|e| backoff::Error::transient(anyhow::Error::from(e)))?;
                                            continue;
                                        }
                                    }

                            Some(UpdateOneof::Ping(_)) => {
                                subscribe_tx
                                    .send(SubscribeRequest {
                                        ping: Some(SubscribeRequestPing { id: 1 }),
                                        ..Default::default()
                                    })
                                    .await
                                    .map_err(|e| backoff::Error::transient(anyhow::Error::from(e)))?;
                            }
                            Some(UpdateOneof::Pong(_)) => {}
                            None => {
                                error!("update not found in the message");
                                break;
                            }
                            _ => {}
                        },
                        Err(e) => {
                            error!("Stream error: {:?}", e);
                            let error_msg = e.to_string();
                            if error_msg.contains("h2 protocol error")
                                || error_msg.contains("connection")
                                || error_msg.contains("timeout") {
                                return Err(backoff::Error::transient(e.into()));
                            } else {
                                return Err(backoff::Error::permanent(e.into()));
                            }
                        }
                    }
                }
            }
        }
        info!("stream closed");
        Err(backoff::Error::transient(anyhow::anyhow!(
            "Stream ended normally"
        )))
    }
}
