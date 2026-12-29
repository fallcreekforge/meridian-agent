use std::cmp::Ordering;

use async_trait::async_trait;
use meridian_credential_store::CredentialKey;
use meridian_store::{
   BatchOutcome,
   BatchProcessHandler,
   BatchProcessType,
   OutboxError,
   Platform,
   SteamIngest,
};
use thiserror::Error;

use super::client::{
   ChangedDates,
   SteamClient,
   SteamClientError,
};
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
   #[error("Could not read the local Steam watermark.")]
   LocalWatermark(#[source] OutboxError),
   #[error(transparent)]
   Destination(#[from] DestinationWatermarkError),
   #[error(transparent)]
   Client(#[from] SteamClientError),
   #[error("Steam returned watermark {steam} below Meridian watermark {meridian}.")]
   WatermarkRegression { steam: u64, meridian: u64 },
}

impl SteamError {
   fn code(&self) -> &'static str {
      match *self {
         Self::LocalWatermark(_) => "STEAM_LOCAL_WATERMARK_FAILED",
         Self::Destination(DestinationWatermarkError::Unavailable) => {
            "DESTINATION_WATERMARK_UNAVAILABLE"
         },
         Self::Destination(DestinationWatermarkError::Invalid) => "DESTINATION_WATERMARK_INVALID",
         Self::Client(SteamClientError::Authentication) => "STEAM_AUTHENTICATION_FAILED",
         Self::Client(SteamClientError::Unavailable) => "STEAM_SERVICE_UNAVAILABLE",
         Self::Client(SteamClientError::Rejected) => "STEAM_REQUEST_REJECTED",
         Self::Client(SteamClientError::InvalidResponse) => "STEAM_INVALID_RESPONSE",
         Self::WatermarkRegression { .. } => "STEAM_WATERMARK_REGRESSION",
         Self::CollectionUnavailable => "STEAM_COLLECTION_UNAVAILABLE",
         Self::ClientInitialization(_) => "STEAM_CLIENT_INITIALIZATION",
         Self::UnrecognizedGame => "STEAM_UNRECOGNIZED_GAME",
      }
   }
}

#[derive(Clone, Copy, Debug, Error)]
pub enum DestinationWatermarkError {
   #[error("The Steam destination watermark is unavailable.")]
   Unavailable,
   #[error("The Steam destination watermark could not be verified.")]
   Invalid,
}

/// Reads acknowledged financial progress for this Steam partner and collection
/// scope.
#[async_trait]
pub trait SteamDestination: Send + Sync {
   /// Return `Ok(None)` only when the destination confirms no checkpoint
   /// exists.
   async fn committed_watermark(&self) -> Result<Option<u64>, DestinationWatermarkError>;
}

pub(crate) fn create_source() -> Result<Box<dyn Producer>, SteamError> {
   Err(SteamError::CollectionUnavailable)
}

/// A Steam platform source with an injected client and store handles.
pub struct SteamSource {
   client:          Box<dyn SteamClient>,
   destination:     Box<dyn SteamDestination>,
   ingest:          Box<dyn SteamIngest>,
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
      destination: Box<dyn SteamDestination>,
      ingest: Box<dyn SteamIngest>,
      batch_processes: BatchProcessHandler,
   ) -> Self {
      Self {
         client,
         destination,
         ingest,
         batch_processes,
      }
   }

   /// Returns changed financial dates and their proposed checkpoint.
   /// An unchanged partner watermark yields `None`.
   async fn financial_ingestion(
      &self,
      context: &ProducerContext<'_>,
   ) -> Result<Option<ChangedDates>, SteamError> {
      let meridian = self.meridian_watermark(context).await?;
      let key = context.credential_store.get(CredentialKey::SteamFinancial);
      let changes = self
         .client
         .get_changed_dates_for_partner(key, meridian)
         .await?;
      match changes.result_highwatermark.cmp(&meridian) {
         Ordering::Equal if changes.dates.is_empty() => Ok(None),
         Ordering::Equal => Err(SteamClientError::InvalidResponse.into()),
         Ordering::Less => {
            Err(SteamError::WatermarkRegression {
               steam: changes.result_highwatermark,
               meridian,
            })
         },
         Ordering::Greater => Ok(Some(changes)),
      }
   }

   async fn meridian_watermark(&self, context: &ProducerContext<'_>) -> Result<u64, SteamError> {
      let local = {
         let mut connection = context
            .connection()
            .await
            .map_err(SteamError::LocalWatermark)?;
         self
            .ingest
            .committed_watermark(&mut connection)
            .await
            .map_err(SteamError::LocalWatermark)?
      };
      match self.destination.committed_watermark().await {
         Ok(destination) => Ok(local.max(destination).unwrap_or_default()),
         Err(DestinationWatermarkError::Unavailable) => {
            local.ok_or_else(|| DestinationWatermarkError::Unavailable.into())
         },
         Err(error) => Err(error.into()),
      }
   }
}

#[async_trait]
impl Producer for SteamSource {
   fn platform(&self) -> Platform {
      Platform::Steam
   }

   async fn poll(&self, context: ProducerContext<'_>) -> Result<(), ProducerError> {
      let mut transaction = context.begin_write().await?;
      let batch_process_id = self
         .batch_processes
         .open_batch_process(
            &mut transaction,
            self.platform(),
            BatchProcessType::FinancialIngestion,
         )
         .await?;
      transaction.commit().await.map_err(OutboxError::from)?;

      let result = match self.financial_ingestion(&context).await {
         Ok(None) => Ok(()),
         Ok(Some(_)) => Err(SteamError::CollectionUnavailable),
         Err(error) => Err(error),
      };
      let message;
      let outcome = match result {
         Ok(()) => BatchOutcome::SuccessfulNoChange,
         Err(ref error) => {
            message = error.to_string();
            BatchOutcome::Failed {
               code:    error.code(),
               message: &message,
            }
         },
      };
      let mut transaction = context.begin_write().await?;
      self
         .batch_processes
         .close_batch_process(&mut transaction, batch_process_id, outcome)
         .await?;
      transaction.commit().await.map_err(OutboxError::from)?;
      result.map_err(ProducerError::from)
   }
}
