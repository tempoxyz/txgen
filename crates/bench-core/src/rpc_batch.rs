//! Optional JSON-RPC batching of `eth_sendRawTransaction`.
//!
//! With a batch size above one, every submission to an endpoint goes through a
//! per-endpoint lane: one task takes whatever submissions are queued (up to the
//! batch size) and sends them as one JSON-RPC batch (one HTTP request), then
//! hands each its own result. Callers keep their own permits, deadlines and
//! metrics; only the wire framing changes.

use alloy_network::AnyNetwork;
use alloy_primitives::TxHash;
use alloy_provider::{DynProvider, Provider};
use alloy_transport::{TransportErrorKind, TransportResult};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
};
use tokio::sync::{mpsc, oneshot};

static BATCH: AtomicUsize = AtomicUsize::new(1);

type Item = (String, oneshot::Sender<TransportResult<TxHash>>);

fn lanes() -> &'static Mutex<HashMap<Arc<str>, mpsc::UnboundedSender<Item>>> {
    static LANES: OnceLock<Mutex<HashMap<Arc<str>, mpsc::UnboundedSender<Item>>>> = OnceLock::new();
    LANES.get_or_init(Default::default)
}

/// Set how many `eth_sendRawTransaction` calls one HTTP request carries (1 = no batching).
pub fn set_rpc_batch(n: usize) {
    BATCH.store(n.max(1), Ordering::Relaxed);
}

/// The configured batch size.
pub fn rpc_batch() -> usize {
    BATCH.load(Ordering::Relaxed)
}

/// Submit one encoded raw transaction through the endpoint's batching lane.
pub(crate) async fn send(
    identity: &Arc<str>,
    provider: &DynProvider<AnyNetwork>,
    encoded: String,
) -> TransportResult<TxHash> {
    let lane = {
        let mut lanes = lanes().lock().expect("batch lanes lock");
        lanes
            .entry(identity.clone())
            .or_insert_with(|| {
                let (tx, rx) = mpsc::unbounded_channel();
                tokio::spawn(run_lane(provider.clone(), rx, rpc_batch()));
                tx
            })
            .clone()
    };
    let (tx, rx) = oneshot::channel();
    lane.send((encoded, tx)).map_err(|_| TransportErrorKind::custom_str("batch lane closed"))?;
    rx.await.map_err(|_| TransportErrorKind::custom_str("batch lane dropped the request"))?
}

async fn run_lane(provider: DynProvider<AnyNetwork>, mut rx: mpsc::UnboundedReceiver<Item>, n: usize) {
    let mut buf = Vec::with_capacity(n);
    loop {
        if rx.recv_many(&mut buf, n).await == 0 {
            return;
        }
        if buf.len() < n {
            // let submissions woken alongside this one join the batch
            tokio::task::yield_now().await;
            while buf.len() < n {
                match rx.try_recv() {
                    Ok(item) => buf.push(item),
                    Err(_) => break,
                }
            }
        }
        let items = std::mem::replace(&mut buf, Vec::with_capacity(n));
        tokio::spawn(send_batch(provider.clone(), items));
    }
}

async fn send_batch(provider: DynProvider<AnyNetwork>, items: Vec<Item>) {
    let client = provider.client();
    let mut batch = alloy_rpc_client::BatchRequest::new(client);
    let mut waiting = Vec::with_capacity(items.len());
    for (encoded, reply) in items {
        match batch.add_call::<_, TxHash>("eth_sendRawTransaction", &(encoded,)) {
            Ok(waiter) => waiting.push((waiter, reply)),
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }
    if let Err(error) = batch.send().await {
        let message = error.to_string();
        for (_, reply) in waiting {
            let _ = reply.send(Err(TransportErrorKind::custom_str(&message)));
        }
        return;
    }
    for (waiter, reply) in waiting {
        let _ = reply.send(waiter.await);
    }
}
