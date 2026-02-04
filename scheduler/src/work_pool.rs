use chrono::{DateTime, Utc};
use dashmap::DashMap;
use std::{clone, sync::{
    Arc, atomic::{AtomicUsize, Ordering}
}};

/// 单个 Worker 的运行状态
#[derive(Debug)]
pub struct WorkerState {
    /// RPC 地址，例如 127.0.0.1:50051
    pub addr: String,

    /// 当前正在执行的任务数量（用于负载均衡）
    pub inflight: AtomicUsize,

    /// 支持的任务类型，例如 ["cpu", "gpu", "bls_verify"]
    pub capabilities: Vec<String>,

    pub last_seen: DateTime<Utc>,
    pub is_active: bool,
    pub lease_ttl: i64,
}

impl WorkerState {
    pub fn new(addr: String, capabilities: Vec<String>) -> Self {
        Self {
            addr,
            inflight: AtomicUsize::new(0),
            capabilities,
            last_seen: DateTime::<Utc>::from(std::time::SystemTime::now()),
            is_active: true,
            lease_ttl: 30, // default lease TTL in seconds
        }
    }
}

/// Worker 集群状态池
#[derive(Clone)]
pub struct WorkerPool {
    workers: Arc<DashMap<String, Arc<WorkerState>>>,
}

impl WorkerPool {
    pub fn new() -> Self {
        Self {
            workers: Arc::new(DashMap::new()),
        }
    }

    /// 注册一个 worker（真实环境来自 etcd watch）
    pub fn add_worker(&self, id: String, worker: WorkerState) {
        self.workers.insert(id, Arc::new(worker));
    }

    /// 移除 worker（lease 过期 / 下线）
    pub fn remove_worker(&self, id: &str) {
        self.workers.remove(id);
    }

    /// 负载均衡选择 worker
    pub fn select_worker(&self, task_type: &str) -> Option<Arc<WorkerState>> {
        self.workers
            .iter()
            .filter(|entry| entry.value().capabilities.contains(&task_type.to_string()))
            .min_by_key(|entry| entry.value().inflight.load(Ordering::Relaxed))
            .map(|entry| entry.value().clone())
    }

    /// 当前 worker 数量（调试用）
    pub fn len(&self) -> usize {
        self.workers.len()
    }

    pub fn snapshot(&self) -> Arc<DashMap<String, Arc<WorkerState>>> {
        self.workers.clone()
    }

    // pub fn set_active(&self, id: &str, active: bool) {
    //     let mut w = self.workers;
    //     if let Some(worker) = w.get_mut(id) {
    //         worker.is_active = active;
    //     }
    // }

    pub fn update_last_seen(&self, worker_id: &str) {
        // self.workers.get_mut(worker_id).map(|mut worker| {
        //     worker.last_seen = Utc::now();
        //     worker.is_active = true;
        // });
        let temp = match self.workers.get(worker_id) {
            Some(w) => w.value().clone(),
            None => {
                self.add_worker(worker_id.to_string(), WorkerState::new(worker_id.to_string(), vec!["gpu".to_string()]));
                return
            },
        };
        let mut binding = temp.clone();
        match Arc::get_mut(&mut binding) {
            Some(w) => {
                w.last_seen = Utc::now();
                w.is_active = true;
            },
            None => return,
        };
    }
}

use serde::Deserialize;

#[derive(Deserialize)]
struct WorkerInfo {
    addr: String,
    capabilities: Vec<String>,
}
