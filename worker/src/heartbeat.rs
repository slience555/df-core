use tokio::time::{sleep, Duration};
use reqwest::Client;
use serde_json::json;
use std::sync::Arc;

#[derive(Clone)]
pub struct Heartbeat {
    worker_id: String,
    addr: String,
    scheduler_addr: String,
    interval_secs: u64,
    client: Arc<Client>,
}

impl Heartbeat {
    pub fn new(worker_id: String, addr: String, scheduler_addr: String, interval_secs: u64) -> Self {
        Self {
            worker_id,
            addr,
            scheduler_addr,
            interval_secs,
            client: Arc::new(Client::new()),
        }
    }

    /// 启动心跳协程
    pub fn start(self) {
        tokio::spawn(async move {
            loop {
                let payload = json!({
                    "worker_id": self.worker_id,
                    "addr": self.addr,
                    "timestamp": chrono::Utc::now().to_string(),
                });

                let url = format!("{}/heartbeat", self.scheduler_addr);

                match self.client.post(&url).json(&payload).send().await {
                    Ok(resp) => {
                        if resp.status().is_success() {
                            tracing::debug!("[Heartbeat] sent successfully");
                        } else {
                            tracing::warn!("[Heartbeat] server responded with {}", resp.status());
                        }
                    }
                    Err(e) => {
                        tracing::warn!("[Heartbeat] send failed: {:?}", e);
                    }
                }

                sleep(Duration::from_secs(self.interval_secs)).await;
            }
        });
    }
}
