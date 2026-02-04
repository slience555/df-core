use scheduler::batch::batch_loop;
use scheduler::core::df::scheduler_service_server::SchedulerServiceServer;
use scheduler::core::{DispatchTask, SchedulerCore, SchedulerGrpc};
use scheduler::heartbeat::create_router;
use scheduler::work_pool::{WorkerPool, WorkerState};
use tonic::Request;
use tracing::info;
use uuid::Uuid;
use etcd_client::{Client, EventType};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};
use tokio::time::Duration;

type WorkerMap = Arc<RwLock<HashMap<String, String>>>;
/*

async fn watch_workers(workers: WorkerMap) -> Result<(), Box<dyn std::error::Error>> {
    let mut client = Client::connect(["127.0.0.1:2379"], None).await?;

    let (_watcher, mut stream) = client
        .watch(
            "/workers/",
            Some(etcd_client::WatchOptions::new().with_prefix()),
        )
        .await?;

    while let Some(resp) = stream.message().await? {
        for event in resp.events() {
            let key = String::from_utf8(event.kv().unwrap().key().to_vec())?;
            let value = event.kv().unwrap().value_str()?.to_string();

            let mut map = workers.write().await;

            match event.event_type() {
                EventType::Put => {
                    map.insert(key.clone(), value.clone());
                    println!("Worker added: {} -> {}", key, value);
                }
                EventType::Delete => {
                    map.remove(&key);
                    println!("Worker removed: {}", key);
                }
            }
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workers: WorkerMap = Arc::new(RwLock::new(HashMap::new()));

    let workers_clone = workers.clone();
    tokio::spawn(async move {
        watch_workers(workers_clone).await.unwrap();
    });
    // 简单等待 worker 出现
    loop {
        let map = workers.read().await;
        if !map.is_empty() {
            break;
        }
        drop(map);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    // 直接连接 worker（第一版不做 registry）
    // let mut client =
    //     WorkerServiceClient::connect("http://127.0.0.1:50051").await?;
    let addr = {
        let map = workers.read().await;
        map.values().next().unwrap().clone()
    };

    let mut client = WorkerServiceClient::connect(format!("http://{}", addr)).await?;
    // 构造任务
    let value: u64 = 21;
    let task = Task {
        task_id: Uuid::new_v4().to_string(),
        payload: value.to_le_bytes().to_vec(),
    };

    println!("Submit task: {}", value);

    let response = client.execute(Request::new(task)).await?;
    let result = response.into_inner();

    let output = u64::from_le_bytes(result.output.try_into().unwrap());

    println!("Task result: {}", output);

    Ok(())
}
*/
use scheduler::etcd_registry::watch_workers;
use tonic::transport::Server;

/* 
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = WorkerPool::new();

    // 启动 etcd 监听任务
    tokio::spawn(watch_workers(pool.clone()));

    let core = SchedulerCore::new(pool);
    let grpc = SchedulerGrpc { core };

    Server::builder()
        .add_service(SchedulerServiceServer::new(grpc))
        .serve("0.0.0.0:6000".parse()?)
        .await?;

    Ok(())
}
*/
const QUEUE_CAP: usize = 2048;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Scheduler...");
    common::logging::init_logging();
    // ===== 1️⃣ WorkerPool（集群状态） =====
    let pool = WorkerPool::new();

    // ===== 2️⃣ etcd 监听（动态集群） =====
    tokio::spawn(watch_workers(pool.clone()));

    // ===== 3️⃣ 调度队列（背压入口） =====
    let (tx, rx) = mpsc::channel(QUEUE_CAP);

    // let task = DispatchTask {
    //     task: scheduler::core::df::Task {
    //         task_id: Uuid::new_v4().to_string(),
    //         task_type: "example".to_string(),
    //         payload: vec![],
    //     },
    //     resp: tokio::sync::oneshot::channel().0, // 哨兵任务，不需要响应
    // };
    // tx.send(task).await.unwrap();
    // ===== 4️⃣ 启动 Batch 调度核心 =====
    tokio::spawn(batch_loop(rx, pool.clone()));

    // ===== 5️⃣ gRPC 接口层 =====
    let grpc = SchedulerGrpc {
        core: SchedulerCore::new_with_sender(tx), // gRPC 收到任务 → 送进队列
    };

    println!("Scheduler listening on 0.0.0.0:6000");

    // 启动 heartbeat HTTP 接口
    // let app = create_router(Arc::new(pool));
    // tokio::spawn(async move {
    //     axum::Server::bind(&"0.0.0.0:7001".parse().unwrap())
    //         .serve(app.into_make_service())
    //         .await
    //         .unwrap();
    // });

    // info!("Scheduler running with heartbeat endpoint at 0.0.0.0:7001");

    Server::builder()
        .add_service(SchedulerServiceServer::new(grpc))
        .serve("0.0.0.0:6000".parse()?)
        .await?;

    Ok(())
}