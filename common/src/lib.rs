use uuid::Uuid;
pub mod task;
pub mod worker;
pub mod logging;
/// Generates a new UUID (version 4).
pub fn generate_uuid() -> Uuid {
    Uuid::new_v4()
}