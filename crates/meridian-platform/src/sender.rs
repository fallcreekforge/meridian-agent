use async_trait::async_trait;
use meridian_credential_store::SecretString;
use meridian_store::{
   Outbox,
   OutboxError,
   SqliteTransaction,
};
use thiserror::Error;

/// Resources supplied to one outbound delivery operation.
pub struct SenderContext<'a> {
   pub meridian_cloud_key: &'a SecretString,
   outbox:                 &'a Outbox,
}

impl<'a> SenderContext<'a> {
   /// Supplies the Meridian Cloud credential and shared outbox for a flush.
   #[must_use]
   pub fn new(meridian_cloud_key: &'a SecretString, outbox: &'a Outbox) -> Self {
      Self {
         meridian_cloud_key,
         outbox,
      }
   }

   /// Starts a write transaction for related dispatch and batch operations.
   /// Commit or roll back before making a network call.
   pub async fn begin_write(&self) -> Result<SqliteTransaction<'_>, OutboxError> {
      self.outbox.begin_write().await
   }
}

#[derive(Debug, Error)]
pub enum SenderError {
   #[error("Outbox dispatch is unavailable.")]
   DispatchUnavailable,
   #[error(transparent)]
   Outbox(#[from] OutboxError),
}

/// Delivers messages from the local outbox to Meridian Cloud.
#[async_trait]
pub trait Sender: Send + Sync {
   /// Drains ready outbox messages and acknowledges successful deliveries.
   async fn flush(&self, context: SenderContext<'_>) -> Result<(), SenderError>;
}
