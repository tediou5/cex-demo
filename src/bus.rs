use crate::types::EventEnvelope;
use anyhow::Result;
use tokio::sync::broadcast;
use tracing::error;

pub struct EventBus {
    sender: broadcast::Sender<EventEnvelope>,
}

pub struct EventReceiver {
    receiver: broadcast::Receiver<EventEnvelope>,
    service_name: String,
}

pub struct EventPublisher {
    sender: broadcast::Sender<EventEnvelope>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity);
        Self { sender }
    }

    pub fn publisher(&self) -> EventPublisher {
        EventPublisher {
            sender: self.sender.clone(),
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
            // Don't process events from our own service
            if envelope.source != self.service_name {
                return Ok(envelope);
            }
            // Skip our own events and continue receiving
        }
    }
}
