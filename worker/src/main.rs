use std::pin::Pin;

use tokio_stream::Stream;
use tonic::{Request, Response, Status, transport::Server};
use worker::{
    df::{
        Task, TaskResult,
        worker_service_server::{WorkerService, WorkerServiceServer},
    }, executor::{ExecutorRegistry, cpu::CpuExecutor}, heartbeat::Heartbeat, registry::WorkerRegistry
};

/*
async fn registry_worker(etcd_endpoints: Vec<&str>, worker_id: String) -> Result<LeaseKeeper, Box<dyn std::error::Error>> {
    let mut client = Client::connect(etcd_endpoints.clone(), None).await?;
    let lease_ttl = 10; // seconds
    let lease = client.lease_grant(lease_ttl, None).await?;
    let lease_id = lease.id();

    let key = format!("/workers/{}", worker_id);
    let value = etcd_endpoints[0].to_string(); // 使用第一个 endpoint 作为地址示例
    client
        .put(key.clone(), value, Some(etcd_client::PutOptions::new().with_lease(lease_id)))
        .await?;
    let (keeper, mut responses) = client.lease_keep_alive(lease_id).await?;

    tokio::spawn(async move {
        loop {
            match responses.message().await {
                Ok(Some(resp)) => {
                    // Successfully renewed lease
                    println!("Lease renewed: {:?}", resp);
                }
                Ok(None) => {
                    // Lease has expired
                    break;
                }
                Err(e) => {
                    eprintln!("Error in lease keep-alive: {}", e);
                    break;
                }
            }
        }
    });
    Ok(keeper)
}

#[derive(Default)]
struct Worker;

#[tonic::async_trait]
impl WorkerService for Worker {
    async fn execute(
        &self,
        request: Request<Task>,
    ) -> Result<Response<TaskResult>, Status> {
        let task = request.into_inner();
        println!("Received task with ID: {}", task.task_id);

        // payload 约定: u64
        let input = u64::from_le_bytes(
            task.payload
                .as_slice()
                .try_into()
                .map_err(|_| Status::invalid_argument("Invalid payload length"))?,
        );
        println!("Executing task with input: {}", input);

        let output = input * 2; // Example task: double the input
        println!("Task output: {}", output);
        // Simulate task execution
        let result = TaskResult {
            task_id: task.task_id,
            success: true,
            output: output.to_le_bytes().to_vec(),
        };

        Ok(Response::new(result))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:50051".parse()?;
    let worker = Worker::default();
    println!("Worker listening on {}", addr);

    let worker_id = Uuid::new_v4().to_string();
    let _lease_keeper = registry_worker(vec!["http://localhost:2379"], worker_id).await?;

    Server::builder()
        .add_service(WorkerServiceServer::new(worker))
        .serve(addr)
        .await?;
    Ok(())
}
 */

/* 
#[derive(Default)]
struct Worker {
    executors: HashMap<String, Arc<dyn Executor>>,
}
#[tonic::async_trait]
impl WorkerService for Worker {
    async fn execute(&self, request: Request<Task>) -> Result<Response<TaskResult>, Status> {
        let task = request.into_inner();

        let exec = self
            .executors
            .get(&task.task_type)
            .ok_or_else(|| Status::unimplemented("unsupported task type"))?
            .clone();

        let result = exec.execute(task);
        Ok(Response::new(result))
    }

    type ExecuteBatchStream = Pin<Box<dyn Stream<Item = Result<TaskResult, Status>> + Send>>;

    async fn execute_batch(
        &self,
        request: Request<tonic::Streaming<Task>>,
    ) -> Result<Response<Self::ExecuteBatchStream>, Status> {
        let mut stream = request.into_inner();
        let mut results = Vec::new();

        while let Some(task) = stream.message().await? {
            let input = u64::from_le_bytes(task.payload.try_into().unwrap());
            let output = input * 2;

            results.push(TaskResult {
                task_id: task.task_id,
                output: output.to_le_bytes().to_vec(),
                success: true,
            });
        }

        let out_stream = tokio_stream::iter(results.into_iter().map(Ok));
        Ok(Response::new(Box::pin(out_stream)))
    }
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:50051".parse()?;
    let worker = Worker::default();
    println!("Worker listening on {}", addr);
    let mut executors: HashMap<String, Arc<dyn Executor>> = HashMap::new();
    executors.insert("cpu".into(), Arc::new(CpuExecutor));
    let _worker_id = Uuid::new_v4().to_string();
    register_worker("127.0.0.1:50051".into(), vec!["cpu".into()]).await?;

    Server::builder()
        .add_service(WorkerServiceServer::new(worker))
        .serve(addr)
        .await?;
    Ok(())
}
*/



#[derive(Clone)]
struct WorkerNode {
    registry: ExecutorRegistry,
}

#[tonic::async_trait]
impl WorkerService for WorkerNode {
    type ExecuteBatchStream = Pin<Box<dyn Stream<Item = Result<TaskResult, Status>> + Send>>;

    async fn execute(
        &self,
        request: Request<Task>,
    ) -> Result<Response<TaskResult>, Status> {
        let task = request.into_inner();
        let exec = self.registry.get(&task.task_type)?;

        Ok(Response::new(exec.execute(task)))
    }

    async fn execute_batch(
        &self,
        request: Request<tonic::Streaming<Task>>,
    ) -> Result<Response<Self::ExecuteBatchStream>, Status> {
        let mut stream = request.into_inner();
        let mut tasks = Vec::new();

        while let Some(task) = stream.message().await? {
            tasks.push(task);
        }

        let exec = self.registry.get(&tasks[0].task_type)?;
        let results = exec.execute_batch(tasks);

        let out_stream = tokio_stream::iter(results.into_iter().map(Ok));
        Ok(Response::new(Box::pin(out_stream)))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Worker...");
    common::logging::init_logging();
    // ===== 1️⃣ Executor 注册 =====
    let mut registry = ExecutorRegistry::new();
    registry.register(Box::new(CpuExecutor));
    // registry.register(Box::new(BatchCpuExecutor));

    // ===== 2️⃣ 注册到 etcd =====
    // register_worker(
    //     "127.0.0.1:50051".into(),
    //     registry.capabilities(),
    // )
    // .await?;
    // 启动 Worker 注册与保活
    let worker_addr = "127.0.0.1:50051".to_string();
    let worker_registry = WorkerRegistry::new(
        worker_addr.clone(),
        vec!["cpu".into(), "batch_cpu".into()],
        30, // lease TTL 30秒
    );

    worker_registry.start();

    println!("[Worker] Registered with id {}", worker_registry.id());

    // ===== 3️⃣ 启动 gRPC 服务 =====
    let node = WorkerNode { registry };

    // let scheduler_addr = "http://127.0.0.1:7001".to_string();

    // Heartbeat::new(worker_registry.id(), worker_addr.clone(), scheduler_addr, 25)
    //     .start();
    Server::builder()
        .add_service(WorkerServiceServer::new(node))
        .serve("0.0.0.0:50051".parse()?)
        .await?;

    Ok(())
}