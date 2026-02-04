use super::Executor;
use crate::df::{Task, TaskResult};
use rayon::prelude::*;
use tracing::info;
pub struct CpuExecutor;

impl Executor for CpuExecutor {
    fn task_type(&self) -> &'static str {
        "cpu"
    }

    fn execute(&self, task: Task) -> TaskResult {
        let input = u64::from_le_bytes(task.payload.try_into().unwrap());
        let output = input * 2;

        TaskResult {
            task_id: task.task_id,
            output: output.to_le_bytes().to_vec(),
            success: true,
        }
    }

    fn execute_batch(&self, tasks: Vec<Task>) -> Vec<TaskResult> {
        // tasks.into_iter().map(|t| self.execute(t)).collect()
        info!("Executing batch of {} CPU tasks", tasks.len());
        tasks
            .into_par_iter()
            .map(|t| TaskResult {
                task_id: t.task_id,
                success: true,
                output: t.payload,
            })
            .collect()
    }
}
