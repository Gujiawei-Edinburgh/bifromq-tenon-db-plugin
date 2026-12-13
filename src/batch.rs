use crate::{config::Batch, payload::SinkRecordPayload};
use std::time::Duration;
use tenon_plugin_sdk::prost::Message;
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, timeout_at},
};

pub struct Write {
    pub records: Box<[SinkRecordPayload]>,
    pub completion: oneshot::Sender<Result<(), String>>,
    pub received: Instant,
}

impl Write {
    fn bytes(&self) -> usize {
        self.records.iter().map(Message::encoded_len).sum()
    }
}

// Reserve a ready-queue slot before collecting. One extra indivisible write
// may be needed to discover that the current batch would exceed its budget.
pub async fn collect(
    limits: Batch,
    mut input: mpsc::Receiver<Write>,
    ready: mpsc::Sender<Vec<Write>>,
) {
    let mut carry = None;
    while let Ok(slot) = ready.reserve().await {
        let first = match carry.take() {
            Some(write) => write,
            None => match input.recv().await {
                Some(write) => write,
                None => break,
            },
        };
        let deadline = first.received + Duration::from_millis(limits.max_delay_ms);
        let mut records = first.records.len();
        let mut bytes = first.bytes();
        let mut batch = vec![first];
        while records < limits.max_records && bytes < limits.max_bytes && Instant::now() < deadline
        {
            let Ok(Some(next)) = timeout_at(deadline, input.recv()).await else {
                break;
            };
            let size = next.bytes();
            if next.records.len() > limits.max_records - records || size > limits.max_bytes - bytes
            {
                carry = Some(next);
                break;
            }
            records += next.records.len();
            bytes += size;
            batch.push(next);
        }
        slot.send(batch);
    }
}
