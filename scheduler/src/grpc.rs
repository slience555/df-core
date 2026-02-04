use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};
use crate::core::DispatchTask;
use crate::core::df::{scheduler_service_server::SchedulerService, Task, TaskResult};

pub struct SchedulerGrpc {
    pub tx: mpsc::Sender<DispatchTask>,
}

#[tonic::async_trait]
impl SchedulerService for SchedulerGrpc {
    async fn submit(
        &self,
        request: Request<Task>,
    ) -> Result<Response<TaskResult>, Status> {
        let (resp_tx, resp_rx) = oneshot::channel();

        let msg = DispatchTask {
            task: request.into_inner(),
            resp: resp_tx,
        };

        self.tx
            .try_send(msg)
            .map_err(|_| Status::resource_exhausted("scheduler overloaded"))?;

        let result = resp_rx.await.map_err(|_| Status::internal("dispatch failed"))??;

        Ok(Response::new(result))
    }
}
