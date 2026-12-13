use super::*;
use crate::{
    config::Batch,
    payload::{Value, value::Value as Scalar},
};
use serde_json::json;
use sqlx::SqlitePool;
use std::time::Duration;

fn channel() -> FlowChannel {
    FlowChannel {
        flow_id: "telemetry".into(),
        channel_id: 0,
    }
}

fn record(id: i64) -> SinkRecordPayload {
    SinkRecordPayload {
        operation: "add".into(),
        values: [
            (
                "id".into(),
                Value {
                    value: Some(Scalar::IntValue(id)),
                },
            ),
            (
                "data".into(),
                Value {
                    value: Some(Scalar::StringValue(r#"{"value":7}"#.into())),
                },
            ),
        ]
        .into(),
    }
}

fn config(url: &str, sql: &str) -> serde_json::Value {
    json!({
        "url": url,
        "pool": {"maxConnections": 1},
        "statements": {"add": {
            "sql": sql,
            "parameters": [
                {"field":"id","type":"int64"},
                {"field":"data","type":"json"}
            ]
        }}
    })
}

fn sqlite() -> (tempfile::NamedTempFile, SqlSink) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let url = format!("sqlite://{}", file.path().display());
    Runtime::new().unwrap().block_on(async {
        let pool = SqlitePool::connect(&url).await.unwrap();
        sqlx::query("CREATE TABLE events (id INTEGER UNIQUE, data TEXT)")
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    });
    let sink = SqlSink::new(config(&url, "INSERT INTO events VALUES (?, ?)")).unwrap();
    (file, sink)
}

fn rows(sink: &SqlSink) -> Vec<(i64, Option<String>)> {
    let Database::Sqlite(pool) = &sink.worker.database else {
        unreachable!()
    };
    sink.runtime.as_ref().unwrap().block_on(async {
        sqlx::query_as("SELECT id, data FROM events ORDER BY rowid")
            .fetch_all(pool)
            .await
            .unwrap()
    })
}

#[test]
fn reverse_poll_order_preserves_admission_and_explicit_null() {
    let (_file, mut sink) = sqlite();
    let mut second = record(2);
    second.values.get_mut("data").unwrap().value = Some(Scalar::NullValue(0));
    sink.runtime.as_ref().unwrap().block_on(async {
        let first = sink.write(channel(), Box::new([record(1)]));
        let next = sink.write(channel(), Box::new([second]));
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::try_join!(biased; next, first).unwrap();
        })
        .await
        .unwrap();
    });
    assert_eq!(rows(&sink), [(1, Some(r#"{"value":7}"#.into())), (2, None)]);
    sink.close();
}

#[test]
fn failed_write_rolls_back_the_whole_transaction() {
    let (_file, mut sink) = sqlite();
    let result = sink
        .runtime
        .as_ref()
        .unwrap()
        .block_on(sink.write(channel(), Box::new([record(1), record(1)])));
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("execute operation")
    );
    assert!(rows(&sink).is_empty());
    sink.close();
}

#[test]
fn startup_rejects_bad_sql_count_and_driver_types() {
    for (sql, error) in [
        ("INSRT broken", "prepare operation"),
        ("CREATE TABLE events (id INTEGER)", "expected 0 parameters"),
    ] {
        let failure = SqlSink::new(config("sqlite::memory:", sql)).err().unwrap();
        assert!(failure.to_string().contains(error), "{failure}");
    }
    let mut value = config("sqlite::memory:", "SELECT ?, ?");
    value["statements"]["add"]["parameters"][1]["type"] = json!("pg.jsonb");
    assert!(
        SqlSink::new(value)
            .err()
            .unwrap()
            .to_string()
            .contains("unsupported")
    );
}

fn write_of(size: usize) -> Write {
    Write {
        records: vec![record(1); size].into_boxed_slice(),
        completion: oneshot::channel().0,
        received: Instant::now(),
    }
}

#[tokio::test]
async fn overflow_flushes_whole_writes_and_oversized_write_runs_alone() {
    let (tx, rx) = mpsc::channel(8);
    let (ready, mut batches) = mpsc::channel(1);
    let limits = Batch {
        max_records: 5,
        max_delay_ms: 1000,
        ..Batch::default()
    };
    for count in [1, 3, 2, 8, 1] {
        tx.send(write_of(count)).await.unwrap();
    }
    drop(tx);
    tokio::spawn(batch::collect(limits, rx, ready));
    let mut sizes = vec![];
    while let Some(batch) = batches.recv().await {
        sizes.push(batch.iter().map(|w| w.records.len()).collect::<Vec<_>>());
    }
    assert_eq!(sizes, [vec![1, 3], vec![2], vec![8], vec![1]]);
}

#[tokio::test]
async fn saturated_ready_queue_waits_for_capacity() {
    let (tx, rx) = mpsc::channel(1);
    let (ready, mut batches) = mpsc::channel(1);
    let limits = Batch {
        max_bytes: 1,
        ..Batch::default()
    };
    tokio::spawn(batch::collect(limits, rx, ready));
    tx.send(write_of(1)).await.unwrap();
    tx.send(write_of(2)).await.unwrap();
    let third = tx.send(write_of(3));
    tokio::pin!(third);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut third)
            .await
            .is_err()
    );
    assert_eq!(batches.recv().await.unwrap()[0].records.len(), 1);
    third.await.unwrap();
    assert_eq!(batches.recv().await.unwrap()[0].records.len(), 2);
    assert_eq!(batches.recv().await.unwrap()[0].records.len(), 3);
}

#[test]
#[ignore = "requires an isolated TEST_DATABASE_URL with an empty events(id BIGINT UNIQUE, data JSON) table"]
fn server_transaction() {
    let url = std::env::var("TEST_DATABASE_URL").unwrap();
    let sql = if url.starts_with("postgres") {
        "INSERT INTO events VALUES ($1, $2)"
    } else {
        "INSERT INTO events VALUES (?, ?)"
    };
    let mut settings = config(&url, sql);
    settings["pool"]["acquireTimeoutMs"] = json!(30_000);
    let mut sink = SqlSink::new(settings).unwrap();
    sink.runtime.as_ref().unwrap().block_on(async {
        sink.write(channel(), Box::new([record(1)])).await.unwrap();
        assert!(
            sink.write(channel(), Box::new([record(2), record(1)]))
                .await
                .is_err()
        );
        let count = "SELECT COUNT(*) FROM events";
        let n: i64 = match &sink.worker.database {
            Database::Postgres(pool) => sqlx::query_scalar(count).fetch_one(pool).await.unwrap(),
            Database::MySql(pool) => sqlx::query_scalar(count).fetch_one(pool).await.unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(n, 1);
    });
    sink.close();
}
