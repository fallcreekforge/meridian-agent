use std::cmp::Ordering;

use async_trait::async_trait;
use futures_util::{
   StreamExt as _,
   TryStreamExt as _,
   stream,
};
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

use super::{
   client::{
      SteamClient,
      SteamClientError,
   },
   sales::collect_detailed_sales,
};
use crate::{
   Producer,
   ProducerContext,
   ProducerError,
};

const MAX_CONCURRENT_DATES: usize = 4;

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
   #[error("Steam returned a sales cursor below the requested cursor.")]
   CursorRegression,
   #[error("Steam returned conflicting lookup values for the same date and identifier.")]
   ConflictingLookup,
   #[error("Steam did not identify an application for a sales row.")]
   MissingSalesApplication,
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
         Self::CursorRegression => "STEAM_CURSOR_REGRESSION",
         Self::ConflictingLookup => "STEAM_CONFLICTING_LOOKUP",
         Self::MissingSalesApplication => "STEAM_MISSING_SALES_APPLICATION",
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

   async fn collect_financial_data(&self, context: &ProducerContext<'_>) -> Result<(), SteamError> {
      let meridian = self.meridian_watermark(context).await?;
      let key = context.credential_store.get(CredentialKey::SteamFinancial);
      let changes = self
         .client
         .get_changed_dates_for_partner(key, meridian)
         .await?;
      match changes.result_highwatermark.cmp(&meridian) {
         Ordering::Equal if changes.dates.is_empty() => Ok(()),
         Ordering::Equal => Err(SteamClientError::InvalidResponse.into()),
         Ordering::Less => {
            Err(SteamError::WatermarkRegression {
               steam: changes.result_highwatermark,
               meridian,
            })
         },
         Ordering::Greater => {
            collect_changed_dates(changes.dates, |date| {
               async move {
                  collect_detailed_sales(self.client.as_ref(), key, date)
                     .await?
                     .flatten()
               }
            })
            .await?;
            // An advanced checkpoint requires atomic finalization, even for
            // zero dates.
            Err(SteamError::CollectionUnavailable)
         },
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

   async fn financial_ingestion(&self, context: &ProducerContext<'_>) -> Result<(), ProducerError> {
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

      let result = self.collect_financial_data(context).await;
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

#[async_trait]
impl Producer for SteamSource {
   fn platform(&self) -> Platform {
      Platform::Steam
   }

   async fn poll(&self, context: ProducerContext<'_>) -> Result<(), ProducerError> {
      self.financial_ingestion(&context).await
   }
}

/// Keep each date's pagination in one future. Dropping the stream cancels
/// outstanding dates on the first error or when the poll is cancelled.
async fn collect_changed_dates<T, F>(
   dates: Vec<String>,
   collect: impl FnMut(String) -> F,
) -> Result<Vec<T>, SteamError>
where
   F: Future<Output = Result<T, SteamError>>,
{
   stream::iter(dates)
      .map(collect)
      .buffer_unordered(MAX_CONCURRENT_DATES)
      .try_collect()
      .await
}

#[cfg(test)]
mod tests {
   use std::{
      cell::RefCell,
      pin::pin,
   };

   use futures_util::FutureExt as _;
   use tokio::sync::oneshot;

   use super::{
      MAX_CONCURRENT_DATES,
      SteamClientError,
      SteamError,
      collect_changed_dates,
   };

   #[derive(Default)]
   struct PendingSales(RefCell<Vec<oneshot::Sender<Result<(), SteamError>>>>);

   impl PendingSales {
      async fn collect(&self, date: String) -> Result<String, SteamError> {
         let (send, receive) = oneshot::channel();
         self.0.borrow_mut().push(send);
         receive.await.unwrap()?;
         Ok(date)
      }
   }

   #[test]
   fn a_finished_date_frees_one_slot_while_earlier_dates_are_pending() {
      let dates: Vec<_> = (1..=MAX_CONCURRENT_DATES + 2)
         .map(|day| format!("2025/05/{day:02}"))
         .collect();
      let sales = PendingSales::default();
      let mut work = pin!(collect_changed_dates(dates.clone(), |date| {
         sales.collect(date)
      }));
      assert!(work.as_mut().now_or_never().is_none());
      assert_eq!(sales.0.borrow().len(), MAX_CONCURRENT_DATES);

      for _ in MAX_CONCURRENT_DATES..dates.len() {
         sales.0.borrow_mut().pop().unwrap().send(Ok(())).unwrap();
         assert!(work.as_mut().now_or_never().is_none());
         assert_eq!(sales.0.borrow().len(), MAX_CONCURRENT_DATES);
      }

      for pending in sales.0.take() {
         pending.send(Ok(())).unwrap();
      }
      let mut results = work.now_or_never().unwrap().unwrap();
      results.sort_unstable();
      assert_eq!(results, dates);
   }

   #[test]
   fn a_failed_date_cancels_pending_dates_and_skips_queued_dates() {
      let dates = (1..=MAX_CONCURRENT_DATES + 1)
         .map(|day| format!("2025/05/{day:02}"))
         .collect();
      let sales = PendingSales::default();
      let mut work = pin!(collect_changed_dates(dates, |date| sales.collect(date)));
      assert!(work.as_mut().now_or_never().is_none());
      let mut pending = sales.0.take();
      assert_eq!(pending.len(), MAX_CONCURRENT_DATES);
      pending
         .pop()
         .unwrap()
         .send(Err(SteamClientError::Unavailable.into()))
         .unwrap();
      assert!(matches!(
         work.now_or_never(),
         Some(Err(SteamError::Client(SteamClientError::Unavailable)))
      ));
      assert!(pending.iter().all(oneshot::Sender::is_closed));
      assert!(sales.0.borrow().is_empty());
   }

   #[test]
   fn dropping_collection_cancels_in_flight_dates() {
      let sales = PendingSales::default();
      let dates = vec![String::from("2025/05/01"), String::from("2025/05/02")];
      {
         let mut work = pin!(collect_changed_dates(dates, |date| sales.collect(date)));
         assert!(work.as_mut().now_or_never().is_none());
         assert_eq!(sales.0.borrow().len(), 2);
      }
      assert!(sales.0.borrow().iter().all(oneshot::Sender::is_closed));
   }
}
