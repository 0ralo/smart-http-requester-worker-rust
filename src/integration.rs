//! Запускаются явно, только на отдельной БД и пустом vhost с очередями API.
use super::*;
use anyhow::ensure;
use lapin::{BasicProperties, Connection, ConnectionProperties, options::BasicPublishOptions};
use schemas::Message;
use sqlx::PgPool;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::oneshot,
    time::Instant,
};
use uuid::Uuid;

async fn insert(pool: &PgPool, url: &str) -> Result<Uuid> {
    Ok(
        sqlx::query_scalar("INSERT INTO tasks(url,max_attempts) VALUES ($1,2) RETURNING id")
            .bind(url)
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL"]
async fn single_owner_and_stale_completion() -> Result<()> {
    let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
    let id = insert(&pool, "https://example.org").await?;
    let original = Message {
        task_id: id,
        expected_count: 0,
    };
    let mut races = JoinSet::new();
    for _ in 0..10 {
        let pool = pool.clone();
        races.spawn(async move { db::claim(&pool, original).await });
    }
    let mut owners = vec![];
    while let Some(joined) = races.join_next().await {
        if let Some(task) = joined?? {
            owners.push(task);
        }
    }
    assert_eq!(owners.len(), 1);
    let first = &owners[0];
    assert_eq!(first.attempt_count, 1);
    assert_eq!(
        db::fail(&pool, id, 1, true, "temporary").await?.as_deref(),
        Some("pending")
    );
    assert!(db::claim(&pool, original).await?.is_none());
    let second = db::claim(
        &pool,
        Message {
            expected_count: 1,
            ..original
        },
    )
    .await?
    .unwrap();
    assert!(!db::complete(&pool, first, "stale").await?);
    assert!(db::fail(&pool, id, 1, false, "stale").await?.is_none());
    assert_eq!(
        db::fail(&pool, id, second.attempt_count, true, "limit")
            .await?
            .as_deref(),
        Some("failed")
    );
    sqlx::query("DELETE FROM tasks WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL and TEST_RMQ_URL in an isolated environment"]
async fn duplicate_and_delayed_retry() -> Result<()> {
    let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
    let conn = Arc::new(
        Connection::connect(
            &std::env::var("TEST_RMQ_URL")?,
            ConnectionProperties::default(),
        )
        .await?,
    );
    let sender = conn.create_channel().await?;
    let queue = sender
        .queue_declare(
            "tasks.queue".into(),
            lapin::options::QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            Default::default(),
        )
        .await?;
    ensure!(
        queue.message_count() == 0 && queue.consumer_count() == 0,
        "use an empty test vhost"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let id = insert(&pool, &format!("http://fixture.test:{}/", addr.port())).await?;
    // Только тестовый клиент перенаправляет fixture.test на локальный сервер.
    let client = reqwest::Client::builder()
        .no_proxy()
        .resolve("fixture.test", addr)
        .build()?;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let _ = socket.read(&mut buf).await.unwrap();
            let status = if count.fetch_add(1, Ordering::SeqCst) == 0 {
                "503 Busy"
            } else {
                "200 OK"
            };
            let reply =
                format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok");
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    let worker = Arc::new(Worker {
        pool: pool.clone(),
        broker: conn.clone(),
        client,
    });
    let (ch, consumer) = rmq::subscribe(&conn, "rust-test", CONCURRENCY).await?;
    let (tx, rx) = oneshot::channel::<()>();
    let running = tokio::spawn(consume(worker, consumer, async move {
        rx.await?;
        Ok(())
    }));
    let start = Instant::now();
    for _ in 0..2 {
        sender
            .basic_publish(
                "tasks.exchange".into(),
                "tasks.queue".into(),
                BasicPublishOptions::default(),
                format!(r#"{{"task_id":"{id}"}}"#).as_bytes(),
                BasicProperties::default(),
            )
            .await?
            .await?;
    }
    timeout(Duration::from_secs(8), async {
        loop {
            let s = db::state(&pool, id).await?.context("missing task")?;
            if s.status == "done" {
                ensure!(s.attempt_count == 2);
                return Ok::<(), anyhow::Error>(());
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    tx.send(()).map_err(|_| anyhow!("consumer stopped"))?;
    running.await??;
    server.abort();
    assert!(start.elapsed() >= Duration::from_millis(950));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let result: String = sqlx::query_scalar("SELECT result->>'result' FROM tasks WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(result, "ok");
    sqlx::query("DELETE FROM tasks WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await?;
    ch.close(200, "done".into()).await?;
    sender.close(200, "done".into()).await?;
    conn.close(200, "done".into()).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL"]
async fn lease_time_is_independent_of_session_timezone() -> Result<()> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL")?)
        .await?;
    let id = insert(&pool, "https://example.org").await?;
    sqlx::query("SET TIME ZONE 'America/New_York'")
        .execute(&pool)
        .await?;
    let msg = Message {
        task_id: id,
        expected_count: 0,
    };
    ensure!(db::claim(&pool, msg).await?.is_some());
    sqlx::query("SET TIME ZONE 'Asia/Tokyo'")
        .execute(&pool)
        .await?;
    assert!(!db::state(&pool, id).await?.unwrap().expired);
    sqlx::query("UPDATE tasks SET updated_at=updated_at-interval '2 minutes' WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await?;
    assert!(db::state(&pool, id).await?.unwrap().expired);
    sqlx::query("DELETE FROM tasks WHERE id=$1")
        .bind(id)
        .execute(&pool)
        .await?;
    Ok(())
}
