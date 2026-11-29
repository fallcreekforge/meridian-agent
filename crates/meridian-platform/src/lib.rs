//! Platform-neutral data collection inside the customer environment.

use async_trait::async_trait;
use meridian_credential_store::CredentialStore;
pub use meridian_store::Platform;
use meridian_store::{
   BatchProcessError,
   Outbox,
   OutboxError,
   PooledSqliteConnection,
   SqliteTransaction,
};
use thiserror::Error;

pub mod meridian_cloud;
pub mod steam;

pub use sender::{
   Sender,
   SenderContext,
   SenderError,
};
use steam::SteamError;

/// Constructs producers for the platform selection.
///
/// Returns a typed error when collection is unavailable for a selected
/// platform.
pub fn create_sources(
   platforms: impl IntoIterator<Item = Platform>,
) -> Result<Vec<Box<dyn Producer>>, ProducerError> {
   match platforms.into_iter().next() {
      Some(Platform::Steam) => Err(SteamError::CollectionUnavailable.into()),
      None => Ok(Vec::new()),
   }
}

#[derive(Debug, Error)]
pub enum ProducerError {
   #[error(transparent)]
   Steam(#[from] SteamError),
   #[error(transparent)]
   Outbox(#[from] OutboxError),
   #[error(transparent)]
   BatchProcess(#[from] BatchProcessError),
}

/// Resources the engine supplies for one producer poll.
pub struct ProducerContext<'a> {
   pub credential_store: &'a dyn CredentialStore,
   outbox:               &'a Outbox,
}

impl<'a> ProducerContext<'a> {
   /// Supplies credentials and access to the shared outbox for a poll.
   pub fn new(credential_store: &'a dyn CredentialStore, outbox: &'a Outbox) -> Self {
      Self {
         credential_store,
         outbox,
      }
   }

   /// Checks out a connection for a standalone ad-hoc SQL phase.
   /// Drop it before starting another database phase or making a network call.
   pub async fn connection(&self) -> Result<PooledSqliteConnection, OutboxError> {
      self.outbox.connection().await
   }

   /// Starts a write transaction for related store operations and ad-hoc SQL.
   /// Commit or roll back before making a network call.
   pub async fn begin_write(&self) -> Result<SqliteTransaction<'_>, OutboxError> {
      self.outbox.begin_write().await
   }
}

/// Capabilities local synchronization requires from a platform integration.
#[async_trait]
pub trait Producer: Send + Sync {
   fn platform(&self) -> Platform;

   async fn poll(&self, context: ProducerContext<'_>) -> Result<(), ProducerError>;
}

mod sender {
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
}
