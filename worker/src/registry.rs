use etcd_client::{Client, LeaseKeepAliveStream, PutOptions};
use serde_json::json;
use tokio::time::{sleep, Duration};
use tracing::{info, warn};
use uuid::Uuid;

pub async fn register_worker(addr: String, capabilities: Vec<String>) -> anyhow::Result<()> {
    let mut client = Client::connect(["http://127.0.0.1:2379"], None).await?;

    let lease = client
        .lease_grant(20, None)
        // .lease_grant(20, Some(LeaseGrantOptions::new()))
        .await?
        .id();

    let worker_id = Uuid::new_v4().to_string();

    let info = json!({
        "addr": addr,
        "capabilities": capabilities
    });

    client
        .put(
            format!("/df/workers/{}", worker_id),
            info.to_string(),
            Some(PutOptions::new().with_lease(lease)),
        )
        .await?;

    // 保活
    let (keeper, mut stream) = client.lease_keep_alive(lease).await?;

    tokio::spawn(async move {
        // 必须将 keeper 移动到 spawn 中，确保它在整个保活期间存活
        let _keeper = keeper;
        loop {
            match stream.message().await {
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
        // keeper 在这里被 drop，结束保活
    });
    // tokio::spawn(async move {
    //     while stream.message().await.unwrap().is_some() {}
    // });

    println!("Worker registered: {}", worker_id);

    Ok(())
}


#[derive(Clone)]
pub struct WorkerRegistry {
    addr: String,
    capabilities: Vec<String>,
    worker_id: String,
    lease_ttl: i64,
}

impl WorkerRegistry {
    /// 创建一个 WorkerRegistry（无需预先连接 etcd）
    pub fn new(addr: String, capabilities: Vec<String>, lease_ttl: i64) -> Self {
        Self {
            addr,
            capabilities,
            worker_id: Uuid::new_v4().to_string(),
            lease_ttl,
        }
    }

    /// 启动注册 + 保活任务
    pub fn start(&self) {
        let worker_id = self.worker_id.clone();
        let addr = self.addr.clone();
        let capabilities = self.capabilities.clone();
        let lease_ttl = self.lease_ttl;

        tokio::spawn(async move {
            loop {
                match Self::register_once(&worker_id, &addr, &capabilities, lease_ttl).await {
                    Ok(_) => {
                        // 成功注册和保活，不打印
                        tracing::info!("[WorkerRegistry] Worker {} registered and lease keepalive active", worker_id);
                    }
                    Err(e) => {
                        eprintln!("[WorkerRegistry] Registration/keepalive failed: {:?}", e);
                        sleep(Duration::from_secs(5)).await; // 重试间隔
                    }
                }
            }
        });
    }

    /// 单次注册 + lease keepalive
    /// 每次调用都会创建新的 etcd 连接，简单且无锁
    async fn register_once(
        worker_id: &str,
        addr: &str,
        capabilities: &Vec<String>,
        lease_ttl: i64,
    ) -> anyhow::Result<()> {
        // 创建独立的 etcd 连接
        let mut client = Client::connect(["http://127.0.0.1:2379"], None).await?;

        // 1️⃣ 创建 lease
        let lease_id = client.lease_grant(lease_ttl, None).await?.id();

        // 2️⃣ 注册 Worker key
        let info = json!({
            "addr": addr,
            "capabilities": capabilities
        });
        client.put(
            format!("/df/workers/{}", worker_id),
            info.to_string(),
            Some(PutOptions::new().with_lease(lease_id)),
        ).await?;
        info!("[WorkerRegistry] Worker {} registered with lease {}", worker_id, lease_id);
        
        // 3️⃣ 保活 lease
        let (mut keeper, mut stream): (_, LeaseKeepAliveStream) = client.lease_keep_alive(lease_id).await?;
        info!("[WorkerRegistry] Lease keepalive started for worker {}", worker_id);
        
        // 保活循环：需要定期调用 keeper.keep_alive() 来发送保活请求
        // 然后从 stream 接收响应
        loop {
            // 等待下一个响应（带超时）
            let result = tokio::time::timeout(
                Duration::from_secs((lease_ttl / 3).max(3) as u64),
                stream.message()
            ).await;
            
            match result {
                Ok(Ok(Some(resp))) => {
                    // 成功收到保活响应
                    info!("[WorkerRegistry] Lease {} keepalive success, TTL: {}", lease_id, resp.ttl());
                    
                    // 立即发送下一次保活请求
                    if let Err(e) = keeper.keep_alive().await {
                        warn!("[WorkerRegistry] Failed to send keepalive request: {:?}", e);
                        break;
                    }
                }
                Ok(Ok(None)) => {
                    warn!("[WorkerRegistry] Lease stream closed, will retry registration");
                    break;
                }
                Ok(Err(e)) => {
                    warn!("[WorkerRegistry] Lease keepalive error: {:?}, retrying...", e);
                    break;
                }
                Err(_) => {
                    warn!("[WorkerRegistry] Lease keepalive timeout, will retry registration");
                    break;
                }
            }
        }
        
        // keeper 和 client 在这里被 drop
        drop(keeper);
        drop(client);

        Ok(())
    }

    /// 获取 worker id（调试用）
    pub fn id(&self) -> String {
        self.worker_id.clone()
    }
}