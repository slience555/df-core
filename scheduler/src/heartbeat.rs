use axum::{
    routing::post,
    Router,
    Json,
};
use serde::Deserialize;
use std::sync::Arc;
use crate::work_pool::WorkerPool;
use chrono::Utc;
use tracing::{info};

#[derive(Deserialize)]
pub struct HeartbeatPayload {
    worker_id: String,
    addr: String,
    timestamp: String,
}

pub fn create_router(pool: Arc<WorkerPool>) -> Router {
    Router::new().route("/heartbeat", post(move |payload: Json<HeartbeatPayload>| {
        let pool = pool.clone();
        async move {
            let p = payload.0;
            pool.update_last_seen(&p.worker_id);
            info!("[Heartbeat] Worker {} @ {} heartbeat received", p.worker_id, p.addr);
            "ok"
        }
    }))
}
