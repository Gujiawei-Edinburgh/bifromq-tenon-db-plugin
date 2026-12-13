# BifroMQ Tenon SQL Sink

The Rust Sink executes named, parameterized SQL operations through SQLx. Each instance has one connection pool for PostgreSQL, MySQL, MariaDB or SQLite.

## Build and install

Cargo fetches the Tenon Rust SDK from [Apache Tenon commit `044a09b`](https://github.com/apache/incubator-bifromq-tenon/commit/044a09b0dbb397d2e2550f036d99a9f30bc4b320). Keep `Cargo.lock` and install the bundler from the same commit.

```sh
cargo test --locked
cargo install --locked --git https://github.com/apache/incubator-bifromq-tenon.git --rev 044a09b0dbb397d2e2550f036d99a9f30bc4b320 cargo-tenon
cargo tenon bundle --locked --release
```

Upload the resulting platform-specific archive to the Runner's `POST /plugins` endpoint. The program ID is `io.github.gujiawei-edinburgh.tenon.sql-sink@0.1.0`.

## Configure an instance

Create the target table first. For example, in PostgreSQL

```sql
CREATE TABLE readings (device_id TEXT, seq BIGINT, PRIMARY KEY (device_id, seq));
```

Set `READINGS_URL` in the plugin process environment to a SQLx connection URL, including any TLS options. Supply this instance configuration. You can also use a literal `url` in place of `urlEnv`.

```json
{
  "urlEnv": "READINGS_URL",
  "statements": {
    "report": {
      "sql": "INSERT INTO readings (device_id, seq) VALUES ($1, $2) ON CONFLICT DO NOTHING",
      "parameters": [
        {"field": "device", "type": "string"},
        {"field": "seq", "type": "int64"}
      ]
    }
  },
  "batch": {"maxRecords": 1000, "maxBytes": 1048576, "maxDelayMs": 10},
  "execution": {
    "maxInFlightTransactionsPerChannel": 1,
    "maxPendingBatchesPerChannel": 2,
    "transactionTimeoutMs": 30000
  }
}
```

For MySQL, MariaDB and SQLite use their native SQL with positional `?` placeholders. Each operation should contain one transactional DML statement without result rows, implicit commits or transaction control. The Sink prepares statements at startup and checks parameter counts and supported backend types. Values and database constraints are checked during execution.

For a Source exposing `device` and `seq`, the Flow script can emit a reading like this

```lua
local b = registry:getBuilder("io.github.gujiawei-edinburgh.tenon.sql-sink@0.1.0")
function main(event)
  if event.type == "source" then
    b:setOperation("report")
    b:putValues("device"):setStringValue(event.payload.device)
    b:putValues("seq"):setIntValue(event.payload.seq)
    emit(b:build())
  end
end
```

## Bindings

Parameters bind in configured order by field name. Missing values fail the write. Extra fields are ignored. Replace all parameter fields when reusing a Lua builder. Use `setNullValue("NULL_VALUE")` for SQL NULL and `setStringValue("null")` for JSON null.

| Configuration type | Payload value |
| --- | --- |
| `bool`, `string`, `bytes` | Corresponding Protobuf scalar |
| `int16`, `int32`, `int64` | Integer within the signed target range |
| `float32`, `float64` | Finite double within range |
| `date`, `uuid`, `json` | ISO date, UUID or JSON string |
| `timestamp_millis` | Unix milliseconds, bound as PostgreSQL UTC timestamp, MySQL UTC datetime or SQLite integer |
| `decimal` | Exact decimal string for PostgreSQL or MySQL/MariaDB |
| `pg.json`, `pg.jsonb` | JSON string using the requested PostgreSQL format |
| `mysql.uint64` | Unsigned or nonnegative integer for MySQL/MariaDB |
| `sqlite.datetime_text` | Unix milliseconds converted to RFC 3339 UTC text |

## Delivery

Each channel batches whole SDK writes in arrival order. The oldest write starts the timer. Zero delay flushes each write immediately. A write over either size target runs alone. The pending batch limit covers batches being collected or waiting to run. The batcher can also hold one overflow write and one input slot. Further writes wait asynchronously in SDK futures, bounded by Tenon's queue read-ahead.

Each transaction executes the configured statements sequentially. Channels share the pool and can execute concurrently. Increasing the per-channel limit above one permits out-of-order commits within a channel. Tenon releases each queue in order. A confirmed commit completes the associated writes. An error or uncertain commit fails the Sink instance. Unreleased records can replay, including previously committed writes. Choose keys and SQL that tolerate duplicates and, when enabling concurrency, reordered updates.

See [configuration limits and defaults](config.schema.json) and the [payload definition](proto/sink_record_payload.proto). For server testing, set `TEST_DATABASE_URL` to an isolated database with an empty `events(id BIGINT UNIQUE, data JSON)` table and run `cargo test --locked server_transaction -- --ignored`. The test writes data to this table.
