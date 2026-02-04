pub mod cpu;
pub mod gpu;

use std::collections::HashMap;
use std::sync::Arc;

use tonic::Status;

use crate::df::Task;
use crate::df::TaskResult;

pub trait Executor: Send + Sync {
    fn task_type(&self) -> &'static str;
    fn execute(&self, task: Task) -> TaskResult;
    fn execute_batch(&self, tasks: Vec<Task>) -> Vec<TaskResult>;
}


// trait BatchExecutor {
//     fn task_type(&self) -> &'static str;
//     fn execute_batch(&self, tasks: Vec<Task>) -> Vec<TaskResult>;
// }

#[derive(Clone)]
pub struct ExecutorRegistry {
    executors: Arc<HashMap<String, Arc<dyn Executor>>>,
}

impl ExecutorRegistry {
    pub fn new() -> Self {
        Self {
            executors: Arc::new(HashMap::new()),
        }
    }

    /// 注册执行器插件
    pub fn register(&mut self, exec: Box<dyn Executor>) {
        let mut map = (*self.executors).clone();
        map.insert(exec.task_type().to_string(), Arc::from(exec));
        self.executors = Arc::new(map);
    }

    /// 查找执行器
    pub fn get(&self, t: &str) -> Result<Arc<dyn Executor>, Status> {
        self.executors
            .get(t)
            .cloned()
            .ok_or_else(|| Status::not_found(format!("executor {} not found", t)))
    }

    /// Worker 上报给 Scheduler 的能力列表
    pub fn capabilities(&self) -> Vec<String> {
        self.executors.keys().cloned().collect()
    }
}
