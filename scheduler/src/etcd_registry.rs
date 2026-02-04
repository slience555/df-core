use etcd_client::{Client, EventType, WatchOptions};
use serde::Deserialize;
use tokio_stream::StreamExt;

use crate::work_pool::{WorkerPool, WorkerState};

#[derive(Deserialize)]
struct WorkerInfo {
    addr: String,
    capabilities: Vec<String>,
}

pub async fn watch_workers(pool: WorkerPool) -> anyhow::Result<()> {
    let mut client = Client::connect(["http://127.0.0.1:2379"], None).await?;

    let (mut watcher, mut stream) = client
        .watch("/df/workers/", Some(WatchOptions::new().with_prefix()))
        .await?;

    println!("Watching worker registry...");

    while let Some(resp) = stream.next().await {
        let resp = resp?;

        for ev in resp.events() {
            let key = String::from_utf8(ev.kv().unwrap().key().to_vec())?;
            let worker_id = key.trim_start_matches("/df/workers/").to_string();

            match ev.event_type() {
                EventType::Put => {
                    let val = ev.kv().unwrap().value();
                    let info: WorkerInfo = serde_json::from_slice(val)?;

                    println!("Worker UP: {} @ {}", worker_id, info.addr);

                    pool.add_worker(worker_id, WorkerState::new(info.addr, info.capabilities));
                }
                EventType::Delete => {
                    println!("Worker DOWN: {}", worker_id);
                    pool.remove_worker(&worker_id);
                }
            }
        }
    }

    Ok(())
}
