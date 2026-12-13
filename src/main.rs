mod batch;
mod bind;
mod config;
mod db;
#[allow(clippy::enum_variant_names)] // Generated from the Lua-facing oneof field names.
mod payload {
    include!(concat!(env!("OUT_DIR"), "/plugin.rs"));
}

use batch::Write;
use config::Config;
use db::Database;
use payload::SinkRecordPayload;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tenon_plugin_sdk::{Error, FlowChannel, SinkProgram, TenonSink};
use tokio::{
    runtime::Runtime,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::Instant,
};

struct Worker {
    config: Config,
    database: Database,
}

impl Worker {
    async fn dispatch(self: Arc<Self>, mut ready: mpsc::Receiver<Vec<Write>>) {
        let limit = self.config.execution.max_in_flight_transactions_per_channel;
        let mut running = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                Some(done) = running.join_next(), if !running.is_empty() => {
                    if !matches!(done, Ok(true)) { return; }
                }
                next = ready.recv(), if running.len() < limit => {
                    let Some(batch) = next else { break };
                    let worker = self.clone();
                    running.spawn(async move {
                        let outcome = worker.database.execute(&worker.config, &batch).await
                            .map_err(|error| error.to_string());
                        for write in batch {
                            let _ = write.completion.send(outcome.clone());
                        }
                        outcome.is_ok()
                    });
                }
            }
        }
        while running.join_next().await.is_some() {}
    }
}

struct Channel {
    input: mpsc::Sender<Write>,
    previous: Option<oneshot::Receiver<()>>,
}

struct SqlSink {
    channels: Mutex<BTreeMap<FlowChannel, Channel>>,
    worker: Arc<Worker>,
    runtime: Option<Runtime>,
}

impl SqlSink {
    fn new(value: serde_json::Value) -> Result<Self, Error> {
        let config: Config = serde_json::from_value(value)?;
        let runtime = Runtime::new()?;
        let database = runtime.block_on(Database::open(&config))?;
        Ok(Self {
            channels: Mutex::default(),
            worker: Arc::new(Worker { config, database }),
            runtime: Some(runtime),
        })
    }

    fn channel(&self) -> Channel {
        let runtime = self.runtime.as_ref().expect("active sink owns runtime");
        let (input, writes) = mpsc::channel(1);
        let (ready, batches) =
            mpsc::channel(self.worker.config.execution.max_pending_batches_per_channel);
        runtime.spawn(batch::collect(self.worker.config.batch, writes, ready));
        runtime.spawn(self.worker.clone().dispatch(batches));
        Channel {
            input,
            previous: None,
        }
    }
}

impl TenonSink<SinkRecordPayload> for SqlSink {
    fn start(&mut self) {}

    fn write(
        &self,
        channel: FlowChannel,
        records: Box<[SinkRecordPayload]>,
    ) -> impl Future<Output = Result<(), Error>> {
        let (completion, result) = oneshot::channel();
        let write = Write {
            records,
            completion,
            received: Instant::now(),
        };
        // The SDK calls write in order but may poll the returned futures in
        // any order. Hand off admission as soon as the preceding send finishes.
        let (admitted, wait) = oneshot::channel();
        let (input, previous) = {
            let mut channels = self.channels.lock().expect("channel registry poisoned");
            let state = channels.entry(channel).or_insert_with(|| self.channel());
            (state.input.clone(), state.previous.replace(wait))
        };
        async move {
            if let Some(previous) = previous {
                previous.await.map_err(|_| "previous write cancelled")?;
            }
            input.send(write).await.map_err(|_| "batcher stopped")?;
            let _ = admitted.send(());
            result
                .await
                .map_err(|_| "transaction worker stopped")?
                .map_err(Error::from)
        }
    }

    fn close(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

fn main() {
    SinkProgram::run(SqlSink::new).await_shutdown();
}

#[cfg(test)]
mod tests;
