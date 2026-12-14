use crate::{configs::RabbitmqSettings, schemas::Message};
use anyhow::{Context, Result, bail, ensure};
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, Consumer,
    message::Delivery,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions,
        BasicQosOptions, ConfirmSelectOptions, QueueBindOptions, QueueDeclareOptions,
    },
    types::FieldTable,
    uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo},
};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

const DLX: &str = "tasks.dlx";
const RETRY_KEYS: [&str; 7] = [
    "tasks.retry.1s",
    "tasks.retry.2s",
    "tasks.retry.4s",
    "tasks.retry.8s",
    "tasks.retry.16s",
    "tasks.retry.32s",
    "tasks.retry.64s",
];

pub async fn connect(cfg: &RabbitmqSettings) -> Result<Connection> {
    let uri = AMQPUri {
        scheme: AMQPScheme::AMQP,
        authority: AMQPAuthority {
            userinfo: AMQPUserInfo {
                username: cfg.user.clone(),
                password: cfg.password.clone(),
            },
            host: cfg.host.clone(),
            port: cfg.port,
        },
        vhost: cfg.vhost.clone(),
        query: AMQPQueryString::default(),
    };
    Ok(Connection::connect_uri(uri, ConnectionProperties::default()).await?)
}

pub async fn subscribe(conn: &Connection, tag: &str, prefetch: u16) -> Result<(Channel, Consumer)> {
    let ch = conn.create_channel().await?;
    ch.queue_declare(
        "tasks.dlq".into(),
        QueueDeclareOptions {
            durable: true,
            ..Default::default()
        },
        FieldTable::default(),
    )
    .await?;
    ch.queue_bind(
        "tasks.dlq".into(),
        DLX.into(),
        "failed".into(),
        QueueBindOptions::default(),
        FieldTable::default(),
    )
    .await?;
    ch.basic_qos(prefetch, BasicQosOptions::default()).await?;
    let consumer = ch
        .basic_consume(
            "tasks.queue".into(),
            tag.into(),
            BasicConsumeOptions {
                no_ack: false,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    Ok((ch, consumer))
}

pub async fn settle(delivery: &Delivery, success: bool) -> Result<()> {
    let sent = if success {
        delivery.ack(BasicAckOptions::default()).await?
    } else {
        delivery
            .nack(BasicNackOptions {
                requeue: true,
                multiple: false,
            })
            .await?
    };
    ensure!(sent, "delivery acknowledgement unavailable");
    Ok(())
}

fn retry_key(attempt: i32) -> Result<&'static str> {
    ensure!(attempt > 0, "attempt must be positive");
    Ok(RETRY_KEYS[(attempt as usize - 1).min(RETRY_KEYS.len() - 1)])
}

pub async fn retry(conn: &Connection, id: Uuid, attempt: i32) -> Result<()> {
    let msg = Message {
        task_id: id,
        expected_count: attempt,
    };
    publish(conn, retry_key(attempt)?, serde_json::to_vec(&msg)?).await
}

pub async fn failed(conn: &Connection, id: Uuid, attempt: i32, reason: &str) -> Result<()> {
    let msg = json!({ "task_id": id, "attempts": attempt, "error": reason });
    publish(conn, "failed", serde_json::to_vec(&msg)?).await
}

async fn publish(conn: &Connection, key: &str, body: Vec<u8>) -> Result<()> {
    timeout(Duration::from_secs(5), async {
        let ch = conn.create_channel().await?;
        ch.confirm_select(ConfirmSelectOptions::default()).await?;
        let confirm = ch
            .basic_publish(
                DLX.into(),
                key.into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                &body,
                BasicProperties::default()
                    .with_content_type("application/json".into())
                    .with_delivery_mode(2),
            )
            .await?
            .await?;
        ch.close(200, "published".into()).await?;
        match confirm {
            Confirmation::Ack(None) => Ok(()),
            Confirmation::Ack(Some(_)) => bail!("unroutable message to {key}"),
            Confirmation::Nack(_) => bail!("broker rejected publication to {key}"),
            Confirmation::NotRequested => bail!("publisher confirms unavailable"),
        }
    })
    .await
    .context("publish timed out")?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backoff_is_bounded() {
        assert!(retry_key(0).is_err());
        for (attempt, key) in [
            (1, "tasks.retry.1s"),
            (2, "tasks.retry.2s"),
            (7, "tasks.retry.64s"),
            (8, "tasks.retry.64s"),
            (20, "tasks.retry.64s"),
        ] {
            assert_eq!(retry_key(attempt).unwrap(), key);
        }
    }

    #[tokio::test]
    #[ignore = "requires TEST_RMQ_URL and the API topology in an isolated vhost"]
    async fn mandatory_no_route_is_an_error() -> Result<()> {
        let url = std::env::var("TEST_RMQ_URL")?;
        let conn = Connection::connect(&url, ConnectionProperties::default()).await?;
        let err = publish(&conn, "test.unbound", b"{}".to_vec())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unroutable"), "{err:#}");
        conn.close(200, "test complete".into()).await?;
        Ok(())
    }
}
