use crate::types::{DedupInfo, EventEnvelope};
use anyhow::Result;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::sync::Mutex;
use tracing::error;

pub struct EventBus {
    sender: broadcast::Sender<EventEnvelope>,
    dedup_state: Arc<Mutex<DedupState>>,
}

pub struct EventReceiver {
    receiver: broadcast::Receiver<EventEnvelope>,
    service_name: String,
}

pub struct EventPublisher {
    sender: broadcast::Sender<EventEnvelope>,
    dedup_state: Arc<Mutex<DedupState>>,
}

struct DedupState {
    last_seen: HashMap<(String, &'static str), u64>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self {
            sender,
            dedup_state: Arc::new(Mutex::new(DedupState::new())),
        }
    }

    pub fn publisher(&self) -> EventPublisher {
        EventPublisher {
            sender: self.sender.clone(),
            dedup_state: self.dedup_state.clone(),
        }
    }

    pub fn subscribe(&self, service_name: &str) -> EventReceiver {
        EventReceiver {
            receiver: self.sender.subscribe(),
            service_name: service_name.to_string(),
        }
    }
}

impl EventPublisher {
    pub async fn publish(&self, envelope: EventEnvelope) -> Result<()> {
        if let Some(info) = envelope.event.dedup_info() {
            if envelope.source != "API" {
                let mut dedup = self.dedup_state.lock().await;
                if !dedup.observe(&envelope.source, info) {
                    return Ok(());
                }
            }
        }

        match self.sender.send(envelope) {
            Ok(_) => Ok(()),
            Err(broadcast::error::SendError(_)) => {
                error!("Event bus send error - no receivers");
                anyhow::bail!("Event bus send error - no receivers")
            }
        }
    }
}

impl EventReceiver {
    pub async fn recv(&mut self) -> Result<EventEnvelope> {
        match self.receiver.recv().await {
            Ok(envelope) => Ok(envelope),
            Err(broadcast::error::RecvError::Closed) => {
                error!("Event bus closed for service: {}", self.service_name);
                anyhow::bail!("Event bus closed for service: {}", self.service_name)
            }
            Err(broadcast::error::RecvError::Lagged(count)) => {
                error!(
                    "Service {} lagged behind by {} messages - this is unacceptable in demo",
                    self.service_name, count
                );
                panic!(
                    "Service {} lagged behind by {} messages - failing fast as designed",
                    self.service_name, count
                );
            }
        }
    }

    pub async fn recv_filtered(&mut self) -> Result<EventEnvelope> {
        loop {
            let envelope = self.recv().await?;
            if envelope.source != self.service_name {
                return Ok(envelope);
            }
        }
    }
}

impl DedupState {
    fn new() -> Self {
        Self {
            last_seen: HashMap::new(),
        }
    }

    fn observe(&mut self, source: &str, info: DedupInfo) -> bool {
        let key = (source.to_string(), info.variant);
        match self.last_seen.entry(key) {
            Entry::Occupied(mut entry) => {
                if info.seq <= *entry.get() {
                    return false;
                }
                entry.insert(info.seq);
                true
            }
            Entry::Vacant(entry) => {
                entry.insert(info.seq);
                true
            }
        }
    }
}
