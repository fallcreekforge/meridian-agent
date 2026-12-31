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
   BatchProcessError,
   BatchProcessHandler,
   BatchProcessIdentity,
   BatchProcessType,
   OutboxError,
   Platform,
   SteamDestinationCheckpoint,
   SteamIngest,
   SteamSalesDate,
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
   #[error("Could not persist the Steam financial batch.")]
   Persistence(#[source] OutboxError),
   #[error("Could not finalize the Steam financial batch.")]
   Finalization(#[source] BatchProcessError),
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
   #[error("Steam financial progress changed during collection. Retry from the new checkpoint.")]
   StaleCollection,
   #[error("Steam returned a sales cursor below the requested cursor.")]
   CursorRegression,
   #[error("Steam returned the same sales aggregate more than once for a date.")]
   DuplicateSalesAggregate,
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
         Self::Destination(DestinationWatermarkError::Regression) => {
            "DESTINATION_WATERMARK_REGRESSION"
         },
         Self::Client(SteamClientError::Authentication) => "STEAM_AUTHENTICATION_FAILED",
         Self::Client(SteamClientError::Unavailable) => "STEAM_SERVICE_UNAVAILABLE",
         Self::Client(SteamClientError::Rejected) => "STEAM_REQUEST_REJECTED",
         Self::Client(SteamClientError::InvalidResponse) => "STEAM_INVALID_RESPONSE",
         Self::WatermarkRegression { .. } => "STEAM_WATERMARK_REGRESSION",
         Self::StaleCollection => "STEAM_STALE_COLLECTION",
         Self::CursorRegression => "STEAM_CURSOR_REGRESSION",
         Self::DuplicateSalesAggregate => "STEAM_DUPLICATE_SALES_AGGREGATE",
         Self::ConflictingLookup => "STEAM_CONFLICTING_LOOKUP",
         Self::MissingSalesApplication => "STEAM_MISSING_SALES_APPLICATION",
         Self::Persistence(OutboxError::EnvelopeTooLarge) => "STEAM_ENVELOPE_TOO_LARGE",
         Self::Persistence(OutboxError::AgentNotRegistered) => "STEAM_AGENT_NOT_REGISTERED",
         Self::Persistence(_) => "STEAM_PERSISTENCE_FAILED",
         Self::Finalization(_) => "STEAM_FINALIZATION_FAILED",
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
   #[error(
      "The destination must confirm its saved Steam checkpoint or a higher value before ingestion \
       can resume."
   )]
   Regression,
}

/// Reads acknowledged financial progress for this Steam partner and collection
/// scope.
#[async_trait]
pub trait SteamDestination: Send + Sync {
   /// Return `Ok(None)` only when the destination confirms no checkpoint
   /// exists.
   async fn committed_watermark(&self) -> Result<Option<u64>, DestinationWatermarkError>;
}

#[derive(Eq, PartialEq)]
struct DiscoveryCheckpoint {
   local:    Option<u64>,
   previous: Option<u64>,
}

impl DiscoveryCheckpoint {
   fn new(
      local: Option<u64>,
      destination: Option<SteamDestinationCheckpoint>,
   ) -> Result<Self, SteamError> {
      if destination.is_some_and(|saved| saved.regression_batch_id.is_some()) {
         return Err(DestinationWatermarkError::Regression.into());
      }
      let previous = local.max(destination.map(|saved| saved.acknowledged));
      Ok(Self { local, previous })
   }
}

struct FinancialCollection {
   checkpoint: DiscoveryCheckpoint,
   next:       u64,
   dates:      Vec<SteamSalesDate>,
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

   async fn collect_financial_data(
      &self,
      context: &ProducerContext<'_>,
      checkpoint: DiscoveryCheckpoint,
   ) -> Result<Option<FinancialCollection>, SteamError> {
      let meridian = checkpoint.previous.unwrap_or_default();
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
         Ordering::Greater => {
            let mut dates = collect_changed_dates(changes.dates, |date| {
               async move {
                  collect_detailed_sales(self.client.as_ref(), key, date)
                     .await?
                     .flatten()
               }
            })
            .await?;
            // Keep application name resolution independent of request
            // completion order.
            dates.sort_unstable_by(|left, right| left.date.cmp(&right.date));
            Ok(Some(FinancialCollection {
               checkpoint,
               next: changes.result_highwatermark,
               dates,
            }))
         },
      }
   }

   async fn discovery_checkpoint(
      &self,
      context: &ProducerContext<'_>,
      batch_id: i64,
      observed: Option<SteamDestinationCheckpoint>,
   ) -> Result<DiscoveryCheckpoint, SteamError> {
      let response = self.destination.committed_watermark().await;
      let mut transaction = context
         .begin_write()
         .await
         .map_err(SteamError::Persistence)?;
      let saved = self
         .ingest
         .destination_checkpoint(&mut transaction)
         .await
         .map_err(SteamError::LocalWatermark)?;
      let destination = match response {
         Ok(verified) => {
            // A confirmed absence contradicts any prior acknowledgement.
            // Pending messages can legitimately put local progress ahead.
            let previous = saved.map(|checkpoint| checkpoint.acknowledged);
            // Only a request that observed this specific regression can clear
            // it. Another contradiction can arrive while the flag stays set.
            if verified >= previous
               && saved != observed
               && saved.is_some_and(|checkpoint| checkpoint.regression_batch_id.is_some())
            {
               return Err(DestinationWatermarkError::Regression.into());
            }
            let updated = previous.max(verified).map(|acknowledged| {
               SteamDestinationCheckpoint {
                  acknowledged,
                  regression_batch_id: (verified < previous).then_some(batch_id),
               }
            });
            if let Some(checkpoint) = updated
               && updated != saved
            {
               self
                  .ingest
                  .save_destination_checkpoint(&mut transaction, checkpoint)
                  .await
                  .map_err(SteamError::Persistence)?;
            }
            updated
         },
         Err(DestinationWatermarkError::Unavailable) => saved,
         Err(error) => return Err(error.into()),
      };
      let local = self
         .ingest
         .committed_watermark(&mut transaction)
         .await
         .map_err(SteamError::LocalWatermark)?;
      // Commit a contradiction before failing this poll so an outage or a
      // restart cannot bypass reconciliation.
      transaction
         .commit()
         .await
         .map_err(OutboxError::from)
         .map_err(SteamError::Persistence)?;
      let checkpoint = DiscoveryCheckpoint::new(local, destination)?;
      if response.is_err() && checkpoint.previous.is_none() {
         return Err(DestinationWatermarkError::Unavailable.into());
      }
      Ok(checkpoint)
   }

   async fn finalize_financial_data(
      &self,
      context: &ProducerContext<'_>,
      batch: BatchProcessIdentity,
      collection: Option<FinancialCollection>,
   ) -> Result<(), SteamError> {
      let mut transaction = context
         .begin_write()
         .await
         .map_err(SteamError::Persistence)?;
      let outcome = if let Some(collection) = collection {
         // BEGIN IMMEDIATE excludes other writers from this check through
         // commit. Reject any overlap, even if our ending watermark is higher.
         let destination = self
            .ingest
            .destination_checkpoint(&mut transaction)
            .await
            .map_err(SteamError::LocalWatermark)?;
         let local = self
            .ingest
            .committed_watermark(&mut transaction)
            .await
            .map_err(SteamError::LocalWatermark)?;
         let current = DiscoveryCheckpoint::new(local, destination)?;
         if current != collection.checkpoint {
            return Err(SteamError::StaleCollection);
         }
         for date in collection.dates {
            self
               .ingest
               .replace_sales_date(&mut transaction, batch.id, &date)
               .await
               .map_err(SteamError::Persistence)?;
         }
         self
            .ingest
            .insert_watermark(
               &mut transaction,
               batch.id,
               collection.checkpoint.previous.unwrap_or_default(),
               collection.next,
            )
            .await
            .map_err(SteamError::Persistence)?;
         self
            .ingest
            .enqueue_messages(&mut transaction, batch, context.application_names)
            .await
            .map_err(|error| {
               match error {
                  OutboxError::UnresolvedSteamApplication => SteamError::UnrecognizedGame,
                  other => SteamError::Persistence(other),
               }
            })?;
         BatchOutcome::Successful
      } else {
         BatchOutcome::SuccessfulNoChange
      };
      self
         .batch_processes
         .close_batch_process(&mut transaction, batch.id, outcome)
         .await
         .map_err(SteamError::Finalization)?;
      transaction
         .commit()
         .await
         .map_err(OutboxError::from)
         .map_err(SteamError::Persistence)
   }

   async fn financial_ingestion(&self, context: &ProducerContext<'_>) -> Result<(), ProducerError> {
      let mut transaction = context.begin_write().await?;
      let batch = self
         .batch_processes
         .open_batch_process(
            &mut transaction,
            self.platform(),
            BatchProcessType::FinancialIngestion,
         )
         .await?;
      let observed = self.ingest.destination_checkpoint(&mut transaction).await;
      transaction.commit().await.map_err(OutboxError::from)?;

      let result = async {
         let observed = observed.map_err(SteamError::LocalWatermark)?;
         let checkpoint = self
            .discovery_checkpoint(context, batch.id, observed)
            .await?;
         let collection = self.collect_financial_data(context, checkpoint).await?;
         self
            .finalize_financial_data(context, batch, collection)
            .await
      }
      .await;
      if let Err(error) = result {
         // Any failed finalization transaction has dropped and rolled back.
         let mut transaction = context.begin_write().await?;
         let outcome = BatchOutcome::Failed {
            code:    error.code(),
            message: &error.to_string(),
         };
         self
            .batch_processes
            .close_batch_process(&mut transaction, batch.id, outcome)
            .await?;
         transaction.commit().await.map_err(OutboxError::from)?;
         return Err(error.into());
      }
      Ok(())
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
