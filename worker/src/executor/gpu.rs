use crate::{df::{Task, TaskResult}, executor::Executor};

pub struct GpuExecutor;

impl Executor for GpuExecutor {
    fn task_type(&self) -> &'static str {
        "gpu"
    }

    fn execute(&self, task: Task) -> TaskResult {
        // CUDA / OpenCL / wgpu
        todo!("GPU task execution not implemented yet")
    }
    
    fn execute_batch(&self, tasks: Vec<Task>) -> Vec<TaskResult> {
        todo!()
    }
}
