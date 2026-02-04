use crate::work_pool::WorkerPool;
use tokio::time::{sleep, Duration};
use tracing::{info, warn};
use std::sync::Arc;


/* 

/// Worker 状态监控器
/// 定期检查 WorkerPool 中每个 Worker 的 last_seen 时间
/// 如果超时，打印 warning；恢复上线也打印 info
pub async fn monitor_workers(pool: Arc<WorkerPool>) {
    const CHECK_INTERVAL_SECS: u64 = 5;

    loop {
        sleep(Duration::from_secs(CHECK_INTERVAL_SECS)).await;

        let snapshot = pool.snapshot(); // 获取当前 Worker 状态
        for (id, worker) in snapshot {
            let now = chrono::Utc::now();
            let last_seen = worker.last_seen;

            let secs = (now - last_seen).num_seconds();

            if !worker.is_active && secs <= 0 {
                // Worker 恢复上线
                info!("[WorkerMonitor] Worker {} back online @ {}",
                    id, worker.addr);
                pool.set_active(&id, true);
            } else if worker.is_active && secs > worker.lease_ttl as i64 {
                // Worker 超时
                warn!("[WorkerMonitor] Worker {} seems down (last seen {}s ago) @ {}",
                    id, secs, worker.addr);
                pool.set_active(&id, false);
            } else {
                // 正常状态，可 debug
                tracing::debug!("[WorkerMonitor] Worker {} OK ({}s ago)", id, secs);
            }
        }
    }
}

*/