use crate::{
    db, http, rmq,
    schemas::{Message, State, Task},
};
use anyhow::{Result, bail};
use lapin::{Connection, message::Delivery};
use sqlx::PgPool;
use std::{sync::Arc, time::Duration};
use tokio::time::sleep;
use tracing::info;
use uuid::Uuid;

pub struct Worker {
    pub pool: PgPool,
    pub broker: Arc<Connection>,
    pub client: reqwest::Client,
}

fn can_repeat(method: &str) -> bool {
    matches!(method, "GET" | "PUT" | "DELETE")
}

fn parse(data: &[u8]) -> Option<Message> {
    let msg: Message = serde_json::from_slice(data).ok()?;
    (!msg.task_id.is_nil() && (0..=20).contains(&msg.expected_count)).then_some(msg)
}

impl Worker {
    // Ok разрешает ACK. Ошибка БД или брокера приводит к NACK с requeue.
    pub async fn process(&self, delivery: &Delivery) -> Result<()> {
        let Some(msg) = parse(&delivery.data) else {
            return rmq::failed(&self.broker, Uuid::nil(), 0, "invalid task message").await;
        };
        let legacy = msg.expected_count == 0
            && delivery
                .properties
                .headers()
                .as_ref()
                .is_some_and(|headers| headers.contains_key("x-death"));
        if legacy {
            return rmq::failed(
                &self.broker,
                msg.task_id,
                0,
                "legacy retry missing expected_count",
            )
            .await;
        }

        // Python может опубликовать ID до фиксации pending или всего пакета.
        let mut delay_ms = 50;
        loop {
            if let Some(task) = db::claim(&self.pool, msg).await? {
                return self.execute(task).await;
            }
            if let Some(state) = db::state(&self.pool, msg.task_id).await? {
                if state.status == "pending"
                    && state.attempt_count == msg.expected_count
                    && state.attempt_count < state.max_attempts
                {
                    continue; // состояние изменилось между UPDATE и SELECT
                }
                if state.status != "BEFORE RMQ" {
                    return self.missed(msg, state, delivery.redelivered).await;
                }
            }
            if delay_ms > 3200 {
                return rmq::failed(
                    &self.broker,
                    msg.task_id,
                    msg.expected_count,
                    "task not ready after waiting for API",
                )
                .await;
            }
            sleep(Duration::from_millis(delay_ms)).await;
            delay_ms *= 2;
        }
    }

    async fn execute(&self, task: Task) -> Result<()> {
        info!(task=%task.id, attempt=task.attempt_count, "executing request");
        match http::execute(&self.client, &task).await {
            Ok(body) => {
                if !db::complete(&self.pool, &task, &body).await? {
                    info!(task=%task.id, "discarded stale result");
                }
                Ok(())
            }
            Err(err) => {
                self.fail(
                    task.id,
                    task.attempt_count,
                    &task.method,
                    &err.reason,
                    err.retryable,
                )
                .await
            }
        }
    }

    async fn fail(
        &self,
        id: Uuid,
        attempt: i32,
        method: &str,
        reason: &str,
        temporary: bool,
    ) -> Result<()> {
        // У POST и PATCH может быть неизвестный внешний результат.
        let retry = temporary && can_repeat(method);
        let Some(status) = db::fail(&self.pool, id, attempt, retry, reason).await? else {
            return Ok(()); // задача уже принадлежит другой попытке
        };
        self.publish_outcome(id, attempt, &status, reason).await
    }

    async fn publish_outcome(
        &self,
        id: Uuid,
        attempt: i32,
        status: &str,
        reason: &str,
    ) -> Result<()> {
        match status {
            "pending" => rmq::retry(&self.broker, id, attempt).await,
            "failed" => rmq::failed(&self.broker, id, attempt, reason).await,
            _ => bail!("unexpected outcome status"),
        }
    }

    // Дубликат никогда не получает право на HTTP через диагностический SELECT.
    async fn missed(&self, msg: Message, s: State, redelivered: bool) -> Result<()> {
        let id = msg.task_id;
        let n = s.attempt_count;
        match s.status.as_str() {
            "done" | "canceled" | "cancelled" => return Ok(()),
            "pending" if n >= s.max_attempts => {
                if db::fail_exhausted(&self.pool, id).await? {
                    return rmq::failed(&self.broker, id, n, "attempt limit reached").await;
                }
                bail!("task changed during cleanup");
            }
            "failed" if redelivered && n == 0 => {
                return rmq::failed(&self.broker, id, n, &s.reason).await;
            }
            "pending" | "running" | "failed" => {}
            _ => return rmq::failed(&self.broker, id, n, "unknown task status").await,
        }
        if n < msg.expected_count {
            return rmq::failed(&self.broker, id, n, "unexpected future attempt").await;
        }
        if !redelivered || n != msg.expected_count + 1 {
            return Ok(());
        }
        if s.status != "running" {
            return self.publish_outcome(id, n, &s.status, &s.reason).await;
        }
        if !s.expired {
            bail!("previous attempt is still running");
        }
        self.fail(
            id,
            n,
            &s.method,
            "previous attempt expired, HTTP outcome unknown",
            true,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn contract_from_python_and_go() {
        let id = "0886a968-178e-46ae-ba5b-ee763be00605";
        let initial = format!(r#"{{"task_id":"{id}"}}"#);
        let retry = format!(r#"{{"task_id":"{id}","expected_count":2}}"#);
        assert_eq!(parse(initial.as_bytes()).unwrap().expected_count, 0);
        let msg = parse(retry.as_bytes()).unwrap();
        assert_eq!(msg.expected_count, 2);
        assert_eq!(serde_json::to_string(&msg).unwrap(), retry);
        assert!(parse(b"{}").is_none());
        assert!(parse(retry.replace(":2}", ":-1}").as_bytes()).is_none());
        assert!(parse(retry.replace(":2}", ":21}").as_bytes()).is_none());
    }
    #[test]
    fn method_policy() {
        for method in ["GET", "DELETE", "PUT"] {
            assert!(can_repeat(method));
        }
        for method in ["POST", "PATCH"] {
            assert!(!can_repeat(method));
        }
    }
}
