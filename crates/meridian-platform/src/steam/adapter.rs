use async_trait::async_trait;
use meridian_store::{
   BatchProcessHandler,
   Platform,
   SteamIngest,
};
use thiserror::Error;

use super::client::SteamClient;
use crate::{
   Producer,
   ProducerContext,
   ProducerError,
};

#[derive(Debug, Error)]
pub enum SteamError {
   #[error("Steam collection is unavailable.")]
   CollectionUnavailable,
   #[error("Could not initialize the Steam HTTP client.")]
   ClientInitialization(#[source] reqwest::Error),
   #[error("Unrecognized game listed in configuration file")]
   UnrecognizedGame,
}

pub(crate) fn create_source() -> Result<Box<dyn Producer>, SteamError> {
   Err(SteamError::CollectionUnavailable)
}

/// A Steam platform source with an injected client and store handles.
#[expect(dead_code)]
pub struct SteamSource {
   client:          Box<dyn SteamClient>,
   ingest:          SteamIngest,
   batch_processes: BatchProcessHandler,
}

#[bon::bon]
impl SteamSource {
   /// Creates a source with a client, a Steam ingestion handle, and a shared
   /// batch lifecycle handler.
   #[builder(start_fn = builder)]
   #[must_use]
   pub fn new(
      client: Box<dyn SteamClient>,
      ingest: SteamIngest,
      batch_processes: BatchProcessHandler,
   ) -> Self {
      Self {
         client,
         ingest,
         batch_processes,
      }
   }
}

#[async_trait]
impl Producer for SteamSource {
   fn platform(&self) -> Platform {
      Platform::Steam
   }

   async fn poll(&self, _context: ProducerContext<'_>) -> Result<(), ProducerError> {
      Err(SteamError::CollectionUnavailable.into())
   }
}
