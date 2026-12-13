use crate::{batch::Write, bind::Backend, config::Config};
use sqlx::{
    Connection, Either, Executor, IntoArguments, MySql, Pool, Postgres, Sqlite, Statement,
    pool::PoolOptions,
};
use std::time::Duration;
use tenon_plugin_sdk::Error;
use tokio::time::timeout;

pub enum Database {
    Postgres(Pool<Postgres>),
    MySql(Pool<MySql>),
    Sqlite(Pool<Sqlite>),
}

impl Database {
    pub async fn open(config: &Config) -> Result<Self, Error> {
        let url = config.validate()?;
        match url.split_once(':').map(|(scheme, _)| scheme) {
            Some("postgres" | "postgresql") => Ok(Self::Postgres(connect(&url, config).await?)),
            Some("mysql" | "mariadb") => Ok(Self::MySql(connect(&url, config).await?)),
            Some("sqlite") => Ok(Self::Sqlite(connect(&url, config).await?)),
            _ => Err("expected a postgres, mysql, mariadb or sqlite URL".into()),
        }
    }

    pub async fn execute(&self, config: &Config, writes: &[Write]) -> Result<(), Error> {
        match self {
            Self::Postgres(pool) => execute(pool, config, writes).await,
            Self::MySql(pool) => execute(pool, config, writes).await,
            Self::Sqlite(pool) => execute(pool, config, writes).await,
        }
    }
}

async fn connect<DB: Backend + sqlx::database::HasStatementCache>(
    url: &str,
    config: &Config,
) -> Result<Pool<DB>, Error>
where
    for<'c> &'c mut DB::Connection: Executor<'c, Database = DB>,
{
    let options = &config.pool;
    let pool = PoolOptions::<DB>::new()
        .min_connections(options.min_connections)
        .max_connections(options.max_connections)
        .acquire_timeout(Duration::from_millis(options.acquire_timeout_ms))
        .idle_timeout(Duration::from_millis(options.idle_timeout_ms))
        .max_lifetime(Duration::from_millis(options.max_lifetime_ms))
        .connect(url)
        .await?;
    let mut conn = pool.acquire().await?;
    for (name, statement) in &config.statements {
        for p in &statement.parameters {
            if !DB::supports(p.kind) {
                return Err(format!(
                    "operation {name:?}: {:?} unsupported by {}",
                    p.kind,
                    DB::NAME
                )
                .into());
            }
        }
        let prepared = (&mut *conn)
            .prepare(&statement.sql)
            .await
            .map_err(|e| format!("prepare operation {name:?}: {e}"))?;
        let count = match prepared.parameters() {
            Some(Either::Left(types)) => types.len(),
            Some(Either::Right(count)) => count,
            None => return Err(format!("operation {name:?}: no parameter metadata").into()),
        };
        if count != statement.parameters.len() {
            return Err(format!(
                "operation {name:?}: expected {count} parameters, configured {}",
                statement.parameters.len()
            )
            .into());
        }
        if !prepared.columns().is_empty() {
            return Err(format!("operation {name:?}: result rows are unsupported").into());
        }
    }
    // PostgreSQL infers types during validation. Execution must prepare with
    // the configured bind types on every connection, including this one.
    conn.clear_cached_statements().await?;
    Ok(pool)
}

async fn execute<DB: Backend>(
    pool: &Pool<DB>,
    config: &Config,
    writes: &[Write],
) -> Result<(), Error>
where
    for<'c> &'c mut DB::Connection: Executor<'c, Database = DB>,
    for<'a> DB::Arguments<'a>: IntoArguments<'a, DB>,
{
    let mut connection = pool.acquire().await?;
    let limit = Duration::from_millis(config.execution.transaction_timeout_ms);
    let result = timeout(limit, async {
        let mut transaction = connection.begin().await?;
        for write in writes {
            for record in &write.records {
                let name = &record.operation;
                let statement = config
                    .statements
                    .get(name)
                    .ok_or_else(|| format!("unknown operation {name:?}"))?;
                let args = DB::arguments(statement, record)
                    .map_err(|e| format!("bind operation {name:?}: {e}"))?;
                if let Err(e) = sqlx::query_with::<DB, _>(&statement.sql, args)
                    .execute(&mut *transaction)
                    .await
                {
                    transaction.rollback().await.map_err(|rollback| {
                        format!("operation {name:?} failed: {e}, rollback failed: {rollback}")
                    })?;
                    return Err::<(), Error>(format!("execute operation {name:?}: {e}").into());
                }
            }
        }
        transaction
            .commit()
            .await
            .map_err(|e| format!("commit unconfirmed: {e}"))?;
        Ok(())
    })
    .await;
    match result {
        Ok(result) => result,
        Err(_) => {
            connection.close_on_drop();
            Err("transaction timed out, commit unconfirmed".into())
        }
    }
}
