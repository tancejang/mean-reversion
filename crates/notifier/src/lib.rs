use async_trait::async_trait;
use domain::traits::{NotificationLevel, NotificationSink};
use domain::{DomainError, DomainResult};
use reqwest::Client;
use serde::Serialize;

pub struct DiscordWebhookNotifier {
    client: Client,
    webhook_url: String,
}

impl DiscordWebhookNotifier {
    pub fn new(webhook_url: String) -> Self {
        Self {
            client: Client::new(),
            webhook_url,
        }
    }
}

#[derive(Serialize)]
struct DiscordPayload {
    content: String,
}

#[async_trait]
impl NotificationSink for DiscordWebhookNotifier {
    async fn notify(&self, level: NotificationLevel, title: &str, body: &str) -> DomainResult<()> {
        let icon = match level {
            NotificationLevel::Info => "[INFO]",
            NotificationLevel::Warn => "[WARN]",
            NotificationLevel::Error => "[ERROR]",
        };
        let content = format!("{icon} {title}\n{body}");
        self.client
            .post(&self.webhook_url)
            .json(&DiscordPayload { content })
            .send()
            .await
            .map_err(|e| DomainError::External(format!("discord notify failed: {e}")))?
            .error_for_status()
            .map_err(|e| DomainError::External(format!("discord status failed: {e}")))?;
        Ok(())
    }
}

pub struct NoopNotifier;

#[async_trait]
impl NotificationSink for NoopNotifier {
    async fn notify(
        &self,
        _level: NotificationLevel,
        _title: &str,
        _body: &str,
    ) -> DomainResult<()> {
        Ok(())
    }
}
