use uuid::Uuid;

#[derive(Clone)]
pub struct Task {
    pub id: Uuid,
    pub payload: Vec<u8>,
}
impl Task {
    pub fn new(payload: Vec<u8>) -> Self {
        Task {
            id: Uuid::new_v4(),
            payload,
        }
    }
}