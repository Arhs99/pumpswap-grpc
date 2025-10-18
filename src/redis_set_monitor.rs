// use redis::aio::Connection;
use log::{debug, error, info, log_enabled, warn, Level};
use redis::{AsyncCommands, Client, Value};
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use tokio::time::Duration;

const BLOCKING_TIME_MS: i32 = 100;

#[derive(Debug, Clone)]
pub enum SetChangeEvent {
    TokenAdded(String),
    TokenRemoved(String),
    BulkUpdate {
        added: Vec<String>,
        removed: Vec<String>,
    },
}

#[derive(Debug, Clone)]
pub struct TokenOperation {
    pub op_type: OperationType,
    pub token: String,
    pub timestamp: u64,
}

#[derive(Debug, Clone)]
pub enum OperationType {
    Add,
    Remove,
}

// ===== LISTENER IMPLEMENTATION =====
pub struct RedisStreamsMonitor {
    redis_client: Client,
    stream_key: String,
    set_key: String,
    current_set: Arc<RwLock<HashSet<String>>>,
    event_tx: broadcast::Sender<SetChangeEvent>,
    consumer_group: String,
    consumer_name: String,
}

impl RedisStreamsMonitor {
    pub async fn new(
        redis_url: &str,
        stream_key: String,
        set_key: String,
        channel_capacity: usize,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let redis_client = Client::open(redis_url)?;
        let (event_tx, _) = broadcast::channel(channel_capacity);

        // Initialize with current set
        let mut conn = redis_client.get_multiplexed_async_connection().await?;
        let initial_set: HashSet<String> = conn.smembers(&set_key).await?;

        info!("Initialized with {} tokens", initial_set.len());

        let consumer_group = format!("{}_group", stream_key);
        let consumer_name = format!("consumer_{}", uuid::Uuid::new_v4());

        // Create consumer group (ignore error if already exists)
        let _: Result<String, _> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(&stream_key)
            .arg(&consumer_group)
            .arg("0-0") // Start from beginning
            .arg("MKSTREAM") // Create stream if doesn't exist
            .query_async(&mut conn)
            .await;

        Ok(Self {
            redis_client,
            stream_key,
            set_key,
            current_set: Arc::new(RwLock::new(initial_set)),
            event_tx,
            consumer_group,
            consumer_name,
        })
    }

    pub async fn run(&self) -> anyhow::Result<()> {
        let mut conn = self.redis_client.get_multiplexed_async_connection().await?;
        let mut consecutive_errors = 0;

        loop {
            // Read from stream with blocking
            let result: Result<Vec<(String, Vec<(String, Vec<(String, Value)>)>)>, _> =
                redis::cmd("XREADGROUP")
                    .arg("GROUP")
                    .arg(&self.consumer_group)
                    .arg(&self.consumer_name)
                    .arg("BLOCK")
                    .arg(BLOCKING_TIME_MS) // Block for 100 ms
                    .arg("COUNT")
                    .arg(10) // Read up to 10 messages at a time
                    .arg("STREAMS")
                    .arg(&self.stream_key)
                    .arg(">") // Read only new messages
                    .query_async(&mut conn)
                    .await;

            match result {
                Ok(streams) => {
                    consecutive_errors = 0;

                    for (stream_name, messages) in streams {
                        if stream_name != self.stream_key {
                            continue;
                        }

                        let mut ids_to_ack = Vec::new();
                        let mut operations = Vec::new();

                        // Parse all operations first
                        for (id, fields) in messages {
                            ids_to_ack.push(id.clone());

                            if let Some(op) = self.parse_operation(&fields) {
                                operations.push(op);
                            }
                        }

                        // Process operations
                        if !operations.is_empty() {
                            self.process_operations(operations).await?;
                        }

                        // Acknowledge processed messages
                        if !ids_to_ack.is_empty() {
                            let acked: i64 = redis::cmd("XACK")
                                .arg(&self.stream_key)
                                .arg(&self.consumer_group)
                                .arg(&ids_to_ack)
                                .query_async(&mut conn)
                                .await?;

                            debug!("Acknowledged {} messages", acked);
                        }
                    }
                }
                Err(e) => {
                    // Check if it's just a timeout (no new messages)
                    if e.to_string().contains("timeout") || e.to_string().contains("nil") {
                        // This is normal - no new messages
                        continue;
                    }

                    consecutive_errors += 1;
                    error!("Error reading from stream: {}", e);

                    if consecutive_errors > 5 {
                        // Reconnect after multiple errors
                        warn!("Too many errors, reconnecting...");
                        conn = self.redis_client.get_multiplexed_async_connection().await?;
                        consecutive_errors = 0;
                    }

                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn parse_operation(&self, fields: &[(String, Value)]) -> Option<TokenOperation> {
        let mut op_type = None;
        let mut token = None;
        let mut timestamp = None;

        for (key, value) in fields {
            match key.as_str() {
                "op" => {
                    if let Value::BulkString(bytes) = value {
                        let op_str = String::from_utf8_lossy(bytes);
                        op_type = match op_str.as_ref() {
                            "ADD" => Some(OperationType::Add),
                            "REM" => Some(OperationType::Remove),
                            _ => None,
                        };
                    }
                }
                "mint" => {
                    if let Value::BulkString(bytes) = value {
                        token = Some(String::from_utf8_lossy(bytes).into_owned());
                    }
                }
                "timestamp" => {
                    if let Value::BulkString(bytes) = value {
                        timestamp = String::from_utf8_lossy(bytes).parse().ok();
                    }
                }
                _ => {}
            }
        }

        match (op_type, token, timestamp) {
            (Some(op_type), Some(token), Some(timestamp)) => Some(TokenOperation {
                op_type,
                token,
                timestamp,
            }),
            _ => {
                warn!("Failed to parse operation from fields: {:?}", fields);
                None
            }
        }
    }

    async fn process_operations(&self, operations: Vec<TokenOperation>) -> anyhow::Result<()> {
        let mut current = self.current_set.write().await;
        let mut added = Vec::new();
        let mut removed = Vec::new();

        for op in operations {
            match op.op_type {
                OperationType::Add => {
                    if current.insert(op.token.clone()) {
                        added.push(op.token);
                    }
                }
                OperationType::Remove => {
                    if current.remove(&op.token) {
                        removed.push(op.token);
                    }
                }
            }
        }

        // Send events
        if added.len() == 1 && removed.is_empty() {
            let _ = self
                .event_tx
                .send(SetChangeEvent::TokenAdded(added[0].clone()));
        } else if removed.len() == 1 && added.is_empty() {
            let _ = self
                .event_tx
                .send(SetChangeEvent::TokenRemoved(removed[0].clone()));
        } else if !added.is_empty() || !removed.is_empty() {
            let _ = self
                .event_tx
                .send(SetChangeEvent::BulkUpdate { added, removed });
        }

        Ok(())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<SetChangeEvent> {
        self.event_tx.subscribe()
    }

    pub async fn get_current_set(&self) -> HashSet<String> {
        self.current_set.read().await.clone()
    }

    // Cleanup method to remove old stream entries
    pub async fn trim_stream(&self, max_len: i64) -> anyhow::Result<()> {
        let mut conn = self.redis_client.get_multiplexed_async_connection().await?;

        let _: i64 = redis::cmd("XTRIM")
            .arg(&self.stream_key)
            .arg("MAXLEN")
            .arg("~") // Approximate trimming for efficiency
            .arg(max_len)
            .query_async(&mut conn)
            .await?;

        Ok(())
    }
}
