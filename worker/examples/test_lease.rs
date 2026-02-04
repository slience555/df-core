use etcd_client::Client;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Testing etcd lease keep-alive...");
    
    // 1. 连接 etcd
    println!("Connecting to etcd...");
    let mut client = match Client::connect(["http://127.0.0.1:2379"], None).await {
        Ok(c) => {
            println!("✅ Connected to etcd successfully");
            c
        }
        Err(e) => {
            eprintln!("❌ Failed to connect to etcd: {}", e);
            eprintln!("Make sure etcd is running: docker run -d -p 2379:2379 -p 2380:2380 quay.io/coreos/etcd:v3.5.0");
            return Err(e.into());
        }
    };
    
    // 2. 创建 lease
    println!("\nCreating lease with TTL=10s...");
    let lease_id = client.lease_grant(10, None).await?.id();
    println!("✅ Lease created: {}", lease_id);
    
    // 3. 注册一个 key
    println!("\nRegistering key with lease...");
    client.put(
        "/test/worker",
        "test-value",
        Some(etcd_client::PutOptions::new().with_lease(lease_id)),
    ).await?;
    println!("✅ Key registered");
    
    // 4. 启动 keep-alive
    println!("\nStarting lease keep-alive...");
    let (mut keeper, mut stream) = client.lease_keep_alive(lease_id).await?;
    println!("✅ Keep-alive stream created (first request already sent)");
    println!("⏰ Waiting for keep-alive messages (will wait 30 seconds)...\n");
    
    // 5. 监听保活消息（设置超时）
    let timeout = Duration::from_secs(30);
    let start = std::time::Instant::now();
    let mut message_count = 0;
    
    loop {
        if start.elapsed() > timeout {
            println!("\n⏱️  Timeout after 30 seconds");
            break;
        }
        
        // 等待响应
        match stream.message().await {
            Ok(Some(resp)) => {
                message_count += 1;
                println!("✅ [{}] Keep-alive response received! TTL: {}", message_count, resp.ttl());
                
                // 立即发送下一个保活请求
                if let Err(e) = keeper.keep_alive().await {
                    println!("❌ Failed to send next keep-alive request: {}", e);
                    break;
                }
                println!("   📤 Sent next keep-alive request");
                
                // 等待一小段时间再继续
                sleep(Duration::from_secs(2)).await;
            }
            Ok(None) => {
                println!("❌ Stream closed (lease expired?)");
                break;
            }
            Err(e) => {
                println!("❌ Error: {:?}", e);
                break;
            }
        }
    }
    
    drop(keeper);
    
    println!("\n\n📊 Summary:");
    println!("   Total keep-alive messages received: {}", message_count);
    if message_count == 0 {
        println!("   ⚠️  WARNING: No keep-alive messages received!");
        println!("   This means the lease will expire and the key will be deleted.");
    }
    
    Ok(())
}

