use serde::Deserialize;
use std::collections::BTreeMap;
use tenon_plugin_sdk::Error;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    pub url: Option<String>,
    pub url_env: Option<String>,
    pub statements: BTreeMap<String, Statement>,
    #[serde(default)]
    pub pool: Pool,
    #[serde(default)]
    pub batch: Batch,
    #[serde(default)]
    pub execution: Execution,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Statement {
    pub sql: String,
    #[serde(default)]
    pub parameters: Vec<Parameter>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameter {
    pub field: String,
    #[serde(rename = "type")]
    pub kind: Kind,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    String,
    Bytes,
    Json,
    Date,
    TimestampMillis,
    Uuid,
    Decimal,
    #[serde(rename = "pg.json")]
    PgJson,
    #[serde(rename = "pg.jsonb")]
    PgJsonb,
    #[serde(rename = "mysql.uint64")]
    MySqlUint64,
    #[serde(rename = "sqlite.datetime_text")]
    SqliteDatetimeText,
}

#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Pool {
    pub min_connections: u32,
    pub max_connections: u32,
    pub acquire_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub max_lifetime_ms: u64,
}

impl Default for Pool {
    fn default() -> Self {
        Self {
            min_connections: 0,
            max_connections: 16,
            acquire_timeout_ms: 5000,
            idle_timeout_ms: 600_000,
            max_lifetime_ms: 1_800_000,
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Batch {
    pub max_records: usize,
    pub max_bytes: usize,
    pub max_delay_ms: u64,
}

impl Default for Batch {
    fn default() -> Self {
        Self {
            max_records: 1000,
            max_bytes: 1_048_576,
            max_delay_ms: 10,
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Execution {
    pub max_in_flight_transactions_per_channel: usize,
    pub max_pending_batches_per_channel: usize,
    pub transaction_timeout_ms: u64,
}

impl Default for Execution {
    fn default() -> Self {
        Self {
            max_in_flight_transactions_per_channel: 1,
            max_pending_batches_per_channel: 2,
            transaction_timeout_ms: 30_000,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<String, Error> {
        if self.statements.is_empty() {
            return Err("configure at least one operation".into());
        }
        for (name, statement) in &self.statements {
            if name.trim().is_empty()
                || statement.sql.trim().is_empty()
                || statement
                    .parameters
                    .iter()
                    .any(|p| p.field.trim().is_empty())
            {
                return Err(
                    format!("invalid operation, SQL or parameter field in {name:?}").into(),
                );
            }
        }
        let pool = &self.pool;
        if pool.max_connections == 0
            || pool.min_connections > pool.max_connections
            || pool.acquire_timeout_ms == 0
            || pool.idle_timeout_ms == 0
            || pool.max_lifetime_ms == 0
            || self.batch.max_bytes == 0
            || self.batch.max_records == 0
            || self.execution.transaction_timeout_ms == 0
            || !(1..=65535).contains(&self.execution.max_pending_batches_per_channel)
            || !(1..=65535).contains(&self.execution.max_in_flight_transactions_per_channel)
        {
            return Err("invalid pool, batch or execution limits".into());
        }
        match (&self.url, &self.url_env) {
            (Some(url), None) => Ok(url.clone()),
            (None, Some(key)) => {
                std::env::var(key).map_err(|_| format!("missing database URL in {key}").into())
            }
            _ => Err("set exactly one of url or urlEnv".into()),
        }
    }
}
