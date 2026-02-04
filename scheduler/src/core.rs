use std::sync::{Arc, atomic::Ordering};

use tokio::sync::{mpsc, oneshot};
use tonic::{Response, Status, Request};
use crate::core::df::scheduler_service_server::SchedulerService;
use crate::core::df::worker_service_client::WorkerServiceClient;
use crate::core::df::{Task, TaskResult};
use crate::work_pool::{WorkerPool, WorkerState};
pub mod df {
    tonic::include_proto!("df");
}

pub struct DispatchTask {
    pub task: Task,
    pub resp: oneshot::Sender<Result<TaskResult, Status>>,
}

pub struct SchedulerCore {
    pub tx: mpsc::Sender<DispatchTask>,
}

impl SchedulerCore {
    pub fn new(pool: WorkerPool) -> Self {
        let (tx, rx) = mpsc::channel(1024); // 👈 全局背压阈值

        tokio::spawn(dispatch_loop(rx, pool));

        Self { tx }
    }

    pub fn new_with_sender(tx: mpsc::Sender<DispatchTask>) -> Self {
        Self { tx }
    }
}

async fn dispatch_loop(
    mut rx: mpsc::Receiver<DispatchTask>,
    pool: WorkerPool,
) {
    while let Some(msg) = rx.recv().await {
        let task_type = msg.task.task_type.clone();

        let worker = match pool.select_worker(&task_type) {
            Some(w) => w,
            None => {
                let _ = msg.resp.send(Err(Status::unavailable("no worker")));
                continue;
            }
        };

        worker.inflight.fetch_add(1, Ordering::Relaxed);

        tokio::spawn(run_task(worker, msg));
    }
}

async fn run_task(worker: Arc<WorkerState>, msg: DispatchTask) {
    let addr = format!("http://{}", worker.addr);

    let result = async {
        let mut client = WorkerServiceClient::connect(addr).await.unwrap();
        let resp = client.execute(Request::new(msg.task)).await?;
        Ok::<_, tonic::Status>(resp.into_inner())
    }
    .await;

    worker.inflight.fetch_sub(1, Ordering::Relaxed);

    let _ = msg.resp.send(result);
}

pub struct SchedulerGrpc {
    pub core: SchedulerCore,
}



#[tonic::async_trait]
impl SchedulerService for SchedulerGrpc {
    async fn submit(
        &self,
        request: Request<Task>,
    ) -> Result<Response<TaskResult>, Status> {
        let (tx, rx) = oneshot::channel();

        let msg = DispatchTask {
            task: request.into_inner(),
            resp: tx,
        };

        // 🚦 背压触发点
        self.core
            .tx
            .try_send(msg)
            .map_err(|_| Status::resource_exhausted("scheduler overloaded"))?;

        // 等待调度执行完成
        let result = rx
            .await
            .map_err(|_| Status::internal("dispatch canceled"))??;

        Ok(Response::new(result))
    }
}
