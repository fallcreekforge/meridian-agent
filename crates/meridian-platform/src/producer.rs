use std::collections::HashSet;

use async_trait::async_trait;
use meridian_credential_store::CredentialStore;
use meridian_store::{
   BatchProcessError,
   Outbox,
   OutboxError,
   Platform,
   PooledSqliteConnection,
   SqliteTransaction,
};
use thiserror::Error;

use crate::steam::SteamError;

#[derive(Debug, Error)]
pub enum ProducerError {
   #[error("{0:?} collection is unavailable.")]
   CollectionUnavailable(Platform),
   #[error(transparent)]
   Steam(#[from] SteamError),
   #[error(transparent)]
   Outbox(#[from] OutboxError),
   #[error(transparent)]
   BatchProcess(#[from] BatchProcessError),
}

/// Resources the engine supplies for one producer poll.
pub struct ProducerContext<'a> {
   pub credential_store:  &'a dyn CredentialStore,
   /// Exact application names configured for this producer's platform.
   pub application_names: &'a HashSet<String>,
   outbox:                &'a Outbox,
}

impl<'a> ProducerContext<'a> {
   /// Supplies the configured names, credentials and outbox access for a poll.
   pub fn new(
      credential_store: &'a dyn CredentialStore,
      outbox: &'a Outbox,
      application_names: &'a HashSet<String>,
   ) -> Self {
      Self {
         credential_store,
         application_names,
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
