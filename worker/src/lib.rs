// 1. 启动
// 2. 注册到 etcd
// 3. 启 gRPC server
// 4. 收到 task → 执行 → 返回

pub mod registry;
pub mod executor;
pub mod heartbeat;
pub mod df {
    tonic::include_proto!("df");
}

