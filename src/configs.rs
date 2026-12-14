use serde::Deserialize;

#[derive(Deserialize)]
pub struct Settings {
    pub database: PostgresSettings,
    pub rabbitmq: RabbitmqSettings,
    pub worker: Worker,
}

#[derive(Deserialize)]
pub struct PostgresSettings {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
}

#[derive(Deserialize)]
pub struct RabbitmqSettings {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub vhost: String,
}

#[derive(Deserialize)]
pub struct Worker {
    pub name: String,
}

pub fn load() -> anyhow::Result<Settings> {
    use anyhow::Context;
    config::Config::builder()
        .set_default("database.host", "127.0.0.1")?
        .set_default("database.port", 5432)?
        .set_default("database.database", "development")?
        .set_default("database.user", "dev")?
        .set_default("rabbitmq.host", "localhost")?
        .set_default("rabbitmq.port", 5672)?
        .set_default("rabbitmq.user", "guest")?
        .set_default("rabbitmq.password", "guest")?
        .set_default("rabbitmq.vhost", "/")?
        .set_default("worker.name", "worker-rust-1")?
        .add_source(config::File::with_name("Settings"))
        .build()
        .context("load Settings.yml")?
        .try_deserialize()
        .context("invalid Settings.yml")
}
