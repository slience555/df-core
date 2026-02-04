use rand::Rng;
use uuid::Uuid;
use tokio::time::{sleep, Duration};

pub mod df {
    tonic::include_proto!("df");
}

use df::{Task, scheduler_service_client::SchedulerServiceClient};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut client =
        SchedulerServiceClient::connect("http://127.0.0.1:6000").await?;

    println!("🚀 Task generator started");
    loop {
        let task = random_task();

        let start = std::time::Instant::now();
        let resp = client.submit(task).await;

        match resp {
            Ok(r) => {
                let cost = start.elapsed().as_millis();
                println!("✅ result={:?} ({} ms)", r.into_inner().output, cost);
            }
            Err(e) => {
                println!("❌ submit failed: {:?}", e);
            }
        }

        sleep(Duration::from_millis(1000)).await; // QPS 控制
    }

}


fn random_task() -> Task {
    let mut rng = rand::thread_rng();

    let task_type = match rng.gen_range(0..3) {
        0 => "cpu",
        1 => "batch_cpu",
        _ => "gpu",
    };

    Task {
        task_id: Uuid::new_v4().to_string(),
        task_type: task_type.into(),
        payload: format!("work-{}", rng.r#gen::<u32>()).as_bytes().to_vec(),
    }
}
