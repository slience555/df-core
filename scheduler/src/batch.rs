use crate::core::DispatchTask;
use crate::core::df::worker_service_client::WorkerServiceClient;
use crate::core::df::{Task, TaskResult};
use crate::work_pool::{WorkerPool, WorkerState};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Duration, Instant, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status};
use tracing::info;
const BATCH_SIZE: usize = 32;
const BATCH_TIMEOUT_MS: u64 = 5;
struct BatchItem {
    tasks: Vec<Task>,
    responders: Vec<oneshot::Sender<Result<TaskResult, Status>>>,
}



pub async fn batch_loop(mut rx: mpsc::Receiver<DispatchTask>, pool: WorkerPool) {
    let mut buffers: HashMap<String, Vec<DispatchTask>> = HashMap::new();

    loop {
        tokio::select! {
            Some(task) = rx.recv() => {
                let entry = buffers.entry(task.task.task_type.clone()).or_default();
                entry.push(task);

                if entry.len() >= BATCH_SIZE {
                    flush_batch(entry.split_off(0), &pool).await;
                }
            }

            _ = sleep(Duration::from_millis(BATCH_TIMEOUT_MS)) => {
                for (_k, buf) in buffers.iter_mut() {
                    if !buf.is_empty() {
                        flush_batch(buf.split_off(0), &pool).await;
                    }
                }
            }
        }
    }
}

async fn flush_batch(batch: Vec<DispatchTask>, pool: &WorkerPool) {
    let task_type = batch[0].task.task_type.clone();

    let worker = match pool.select_worker(&task_type) {
        Some(w) => w,
        None => {
            for t in batch {
                let _ = t.resp.send(Err(Status::unavailable("no worker")));
            }
            return;
        }
    };

    worker.inflight.fetch_add(1, Ordering::Relaxed);

    tokio::spawn(async move {
        let result = run_batch(worker.clone(), batch).await;
        worker.inflight.fetch_sub(1, Ordering::Relaxed);
    });
}


pub async fn run_batch(
    worker: Arc<WorkerState>,
    batch: Vec<DispatchTask>,
) -> Result<(), tonic::Status> {
    let addr = format!("http://{}", worker.addr);
    info!("addr: {}", addr);
    let mut client = WorkerServiceClient::connect(addr).await.unwrap();

    // ====== 👇 关键修复点：拆 ownership ======
    let mut tasks = Vec::with_capacity(batch.len());
    let mut responders = Vec::with_capacity(batch.len());

    for item in batch {
        tasks.push(item.task);
        responders.push(item.resp);
    }
    // batch 生命周期到此结束，不再被使用
    // =======================================

    let (tx, rx) = mpsc::channel(tasks.len());

    // 发送任务到 stream（这里 move tasks 没问题）
    tokio::spawn(async move {
        for task in tasks {
            if tx.send(task).await.is_err() {
                break;
            }
        }
    });

    let response = client
        .execute_batch(Request::new(ReceiverStream::new(rx)))
        .await?;

    let mut resp_stream = response.into_inner();
    let mut results = Vec::new();

    while let Some(res) = resp_stream.message().await? {
        results.push(res);
    }
    println!("Batch results received: {:?}", results);
    // ====== 回传结果 ======
    for (i, resp_tx) in responders.into_iter().enumerate() {
        let result = results
            .get(i)
            .cloned()
            .ok_or_else(|| Status::internal("missing batch result"));

        let _ = resp_tx.send(result);
    }

    Ok(())
}
