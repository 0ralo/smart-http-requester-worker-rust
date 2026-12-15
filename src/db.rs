use crate::configs::PostgresSettings;
use crate::schemas::{Message, State, Task};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Result};
use std::time::Duration;
use uuid::Uuid;

pub async fn connect(cfg: &PostgresSettings) -> Result<PgPool> {
    let opts = PgConnectOptions::new()
        .host(&cfg.host)
        .port(cfg.port)
        .username(&cfg.user)
        .password(&cfg.password)
        .database(&cfg.database)
        .options([("statement_timeout", "5000")]);
    PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(opts)
        .await
}

// В текущей схеме updated_at — TIMESTAMP без зоны. Оба воркера записывают и сравнивают UTC.
// Этот UPDATE без внешней транзакции завершается до отправки HTTP.
// Только обработчик, получивший Some(Task), имеет право выполнить запрос.
pub async fn claim(pool: &PgPool, msg: Message) -> Result<Option<Task>> {
    sqlx::query_as!(
        Task,
        r#"UPDATE tasks
           SET status = 'running', attempt_count = attempt_count + 1,
               updated_at = timezone('UTC', NOW()), result = NULL
           WHERE id = $1 AND status = 'pending'
             AND attempt_count = $2 AND attempt_count < max_attempts
           RETURNING id, url, method, headers, body, attempt_count"#,
        msg.task_id,
        msg.expected_count
    )
    .fetch_optional(pool)
    .await
}

pub async fn state(pool: &PgPool, id: Uuid) -> Result<Option<State>> {
    sqlx::query_as!(
        State,
        r#"SELECT status, attempt_count, max_attempts, method,
                  COALESCE(result->>'error', '') AS "reason!",
                  (updated_at IS NULL OR updated_at < timezone('UTC', NOW()) - INTERVAL '60 seconds') AS "expired!"
           FROM tasks WHERE id = $1"#,
        id
    )
    .fetch_optional(pool)
    .await
}

// Ноль обновлённых строк означает, что попытка уже потеряла право на запись.
pub async fn complete(pool: &PgPool, task: &Task, body: &str) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE tasks
         SET status = 'done', updated_at = timezone('UTC', NOW()),
             result = jsonb_build_object('result', $3::text)
         WHERE id = $1 AND status = 'running' AND attempt_count = $2",
        task.id,
        task.attempt_count,
        body
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn fail(
    pool: &PgPool,
    id: Uuid,
    attempt: i32,
    retryable: bool,
    reason: &str,
) -> Result<Option<String>> {
    sqlx::query_scalar!(
        "UPDATE tasks
         SET status = CASE WHEN $3::boolean AND attempt_count < max_attempts
                           THEN 'pending' ELSE 'failed' END,
             updated_at = timezone('UTC', NOW()), result = jsonb_build_object('error', $4::text)
         WHERE id = $1 AND status = 'running' AND attempt_count = $2
         RETURNING status",
        id,
        attempt,
        retryable,
        reason
    )
    .fetch_optional(pool)
    .await
}

// Обрабатывает старые записи и max_attempts <= 0 без HTTP.
pub async fn fail_exhausted(pool: &PgPool, id: Uuid) -> Result<bool> {
    let result = sqlx::query!(
        "UPDATE tasks
         SET status = 'failed', updated_at = timezone('UTC', NOW()),
             result = jsonb_build_object('error', 'attempt limit reached')
         WHERE id = $1 AND status = 'pending' AND attempt_count >= max_attempts",
        id
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}
