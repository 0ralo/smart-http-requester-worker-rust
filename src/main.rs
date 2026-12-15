mod configs;
mod db;
mod http;
mod rmq;
mod schemas;
mod worker;

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use lapin::{Consumer, message::Delivery};
use std::{sync::Arc, time::Duration};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, fmt};
use worker::Worker;

const CONCURRENCY: u16 = 5;

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let cfg = configs::load()?;
    let pool = db::connect(&cfg.database)
        .await
        .context("connect PostgreSQL")?;
    let broker = Arc::new(
        rmq::connect(&cfg.rabbitmq)
            .await
            .context("connect RabbitMQ")?,
    );
    let worker = Arc::new(Worker {
        pool,
        broker: broker.clone(),
        client: http::client()?,
    });
    let (_channel, consumer) = rmq::subscribe(&broker, &cfg.worker.name, CONCURRENCY).await?;
    info!(concurrency = CONCURRENCY, "listening on tasks.queue");
    let result = consume(worker, consumer, shutdown()).await;
    // Доставки, которые остались неподтверждёнными, вернутся в очередь.
    let closed = timeout(Duration::from_secs(5), broker.close(200, "stopping".into())).await;
    result?;
    closed.context("broker close timed out")??;
    Ok(())
}

async fn shutdown() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            _ = term.recv() => {},
            result = tokio::signal::ctrl_c() => result?,
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn handle(worker: Arc<Worker>, delivery: Delivery) -> Result<()> {
    let result = timeout(Duration::from_secs(45), worker.process(&delivery))
        .await
        .context("handler timed out")
        .and_then(|r| r);
    if let Err(ref err) = result {
        warn!(delivery=delivery.delivery_tag, error=%err, "requeueing delivery");
        sleep(Duration::from_secs(1)).await;
    }
    timeout(
        Duration::from_secs(5),
        rmq::settle(&delivery, result.is_ok()),
    )
    .await
    .context("ACK/NACK timeout")?
}

async fn consume(
    worker: Arc<Worker>,
    mut consumer: Consumer,
    stop: impl Future<Output = Result<()>>,
) -> Result<()> {
    let mut tasks: JoinSet<Result<()>> = JoinSet::new();
    tokio::pin!(stop);
    let result = loop {
        tokio::select! {
            biased;
            result = &mut stop => break result,
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(err) = joined.context("handler panicked").and_then(|r| r) {
                    break Err(err);
                }
            }
            next = consumer.next(), if tasks.len() < usize::from(CONCURRENCY) => {
                match next {
                    Some(Ok(delivery)) => { tasks.spawn(handle(worker.clone(), delivery)); }
                    Some(Err(err)) => break Err(err.into()),
                    None => break Err(anyhow!("RabbitMQ consumer closed")),
                }
            }
        }
    };
    info!(active = tasks.len(), "stopping consumer");
    let drain = async {
        let mut first_error = None;
        while let Some(joined) = tasks.join_next().await {
            if let Err(err) = joined.context("handler panicked").and_then(|r| r) {
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    };
    match timeout(Duration::from_secs(50), drain).await {
        Ok(drained) => result.and(drained),
        Err(_) => bail!("shutdown timed out"),
    }
}

#[cfg(test)]
mod integration;
