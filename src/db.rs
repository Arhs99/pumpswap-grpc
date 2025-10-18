use anyhow::Result;
use deadpool_postgres::{Config, Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use tokio_postgres::NoTls;

pub type DbPool = Pool;

pub fn create_pool(database_url: &str) -> Result<DbPool> {
    let config = database_url.parse::<tokio_postgres::Config>()?;

    let mgr_config = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };

    let mgr = Manager::from_config(config, NoTls, mgr_config);

    let pool = Pool::builder(mgr)
        .max_size(16) // Maximum connections
        .build()
        .unwrap();

    Ok(pool)
}
