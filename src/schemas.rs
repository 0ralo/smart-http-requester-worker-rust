use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Message {
    pub task_id: Uuid,
    // Первое сообщение от Python содержит только task_id.
    #[serde(default)]
    pub expected_count: i32,
}

pub struct Task {
    pub id: Uuid,
    pub url: String,
    pub method: String,
    pub headers: Option<serde_json::Value>,
    pub body: Option<String>,
    pub attempt_count: i32,
}

pub struct State {
    pub status: String,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub method: String,
    pub reason: String,
    pub expired: bool,
}
