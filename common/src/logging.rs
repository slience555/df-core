use tracing_subscriber::{fmt, EnvFilter};
use tracing::{info, warn, error, debug};

/// 初始化日志系统
pub fn init_logging() {
    // EnvFilter 支持从 RUST_LOG 环境变量控制日志级别
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));

    // 输出到终端 + 文件（文件可以用 tracing-appender 扩展）
    fmt()
        .with_env_filter(filter)
        .with_target(false)  // 不打印 module 路径
        .init();

    info!("Logging initialized");
}

// use tracing_appender::rolling::{RollingFileAppender, Rotation, daily};
// use tracing_subscriber::fmt::writer::MakeWriter;

// pub fn init_logging_file(log_dir: &str) {
//     let file_appender = daily(log_dir, "scheduler.log");

//     tracing_subscriber::fmt()
//         .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
//         .with_writer(file_appender)
//         .init();

//     info!("Logging initialized with file");
// }
