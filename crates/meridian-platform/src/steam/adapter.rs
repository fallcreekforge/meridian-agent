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
   SteamPendingCoverage,
   SteamRepair,
   SteamRepairGuard,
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
   #[error("The configured Steam applications differ from the saved checkpoint.")]
   ScopeMismatch,
   #[error("Another collector is repairing Steam financial data.")]
   RepairInProgress,
   #[error("Could not read the local Steam watermark.")]
   LocalWatermark(#[source] OutboxError),
   #[error(transparent)]
   Destination(#[from] DestinationWatermarkError),
   #[error(transparent)]
   Client(#[from] SteamClientError),
   #[error("Steam returned watermark {steam} below Meridian watermark {meridian}.")]
   WatermarkRegression { steam: u64, meridian: u64 },
   #[error(
      "Steam returned watermark {steam} before the required repair target {required_through}."
   )]
   IncompleteRepair {
      steam:            u64,
      required_through: u64,
   },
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
   fn checkpoint_error(error: OutboxError) -> Self {
      match error {
         OutboxError::SteamScopeMismatch => Self::ScopeMismatch,
         OutboxError::UnresolvedSteamApplication => Self::UnrecognizedGame,
         other => Self::LocalWatermark(other),
      }
   }

   fn code(&self) -> &'static str {
      match *self {
         Self::ScopeMismatch => "STEAM_SCOPE_MISMATCH",
         Self::RepairInProgress => "STEAM_REPAIR_IN_PROGRESS",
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
         Self::IncompleteRepair { .. } => "STEAM_INCOMPLETE_REPAIR",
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
   #[error("The Steam destination checkpoint changed during reconciliation.")]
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FinancialIngestionPlan {
   Continue {
      from: u64,
   },
   Recollect {
      from:             u64,
      required_through: u64,
   },
}

impl FinancialIngestionPlan {
   fn start(self) -> u64 {
      match self {
         Self::Continue { from } | Self::Recollect { from, .. } => from,
      }
   }

   fn select(
      verified: u64,
      saved: Option<SteamDestinationCheckpoint>,
      coverage: SteamPendingCoverage,
   ) -> Self {
      let acknowledged = saved.map_or(verified, |state| state.acknowledged);
      let required = saved
         .and_then(|state| state.repair)
         .map_or(0, |repair| repair.required_through);
      let target = coverage.through.max(acknowledged).max(required);
      let regression = saved.is_some_and(|state| {
         verified < state.verified || (state.repair.is_some() && verified < acknowledged)
      });
      if verified < target && (regression || !coverage.complete || coverage.through < target) {
         Self::Recollect {
            from:             verified,
            required_through: target,
         }
      } else {
         Self::Continue {
            from: verified.max(coverage.through),
         }
      }
   }
}

struct DiscoveryCheckpoint {
   local:         Option<u64>,
   destination:   Option<SteamDestinationCheckpoint>,
   coverage:      SteamPendingCoverage,
   plan:          FinancialIngestionPlan,
   deferred:      Option<SteamDestinationCheckpoint>,
   _repair_guard: Option<SteamRepairGuard>,
}

struct FinancialCollection {
   next:  u64,
   dates: Vec<SteamSalesDate>,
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
      plan: FinancialIngestionPlan,
   ) -> Result<Option<FinancialCollection>, SteamError> {
      let meridian = plan.start();
      let key = context.credential_store.get(CredentialKey::SteamFinancial);
      let changes = self
         .client
         .get_changed_dates_for_partner(key, meridian)
         .await?;
      if let FinancialIngestionPlan::Recollect {
         required_through, ..
      } = plan
         && changes.result_highwatermark < required_through
      {
         return Err(SteamError::IncompleteRepair {
            steam: changes.result_highwatermark,
            required_through,
         });
      }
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
         .destination_checkpoint(&mut transaction, context.application_names)
         .await
         .map_err(SteamError::checkpoint_error)?;
      let verified = match response {
         Ok(value) => {
            if saved != observed {
               return Err(DestinationWatermarkError::Regression.into());
            }
            Some(value.unwrap_or_default())
         },
         Err(DestinationWatermarkError::Unavailable) => saved.map(|state| state.verified),
         Err(error) => return Err(error.into()),
      };
      let local = self
         .ingest
         .committed_watermark(&mut transaction)
         .await
         .map_err(SteamError::checkpoint_error)?;
      let from = verified
         .or(local)
         .ok_or(DestinationWatermarkError::Unavailable)?;
      let coverage = self
         .ingest
         .pending_coverage(&mut transaction, from, context.application_names)
         .await
         .map_err(SteamError::checkpoint_error)?;
      let Some(verified) = verified else {
         if !coverage.complete || coverage.through > from {
            return Err(DestinationWatermarkError::Unavailable.into());
         }
         transaction
            .commit()
            .await
            .map_err(OutboxError::from)
            .map_err(SteamError::Persistence)?;
         return Ok(DiscoveryCheckpoint {
            local,
            destination: None,
            coverage,
            plan: FinancialIngestionPlan::Continue { from },
            deferred: None,
            _repair_guard: None,
         });
      };
      let plan = FinancialIngestionPlan::select(verified, saved, coverage);
      let repair = match plan {
         FinancialIngestionPlan::Recollect {
            required_through, ..
         } => {
            Some(SteamRepair {
               batch_id,
               required_through,
            })
         },
         FinancialIngestionPlan::Continue { .. } => None,
      };
      let repair_guard = if repair.is_some() {
         self
            .ingest
            .try_claim_repair(&mut transaction)
            .await
            .map_err(SteamError::Persistence)?
      } else {
         None
      };
      // A competing poll can invalidate a stale start with fresh evidence,
      // but repeated observations must leave the live claimant in place.
      let busy = repair.is_some() && repair_guard.is_none();
      if busy && saved.is_some_and(|state| state.verified == verified) {
         return Err(SteamError::RepairInProgress);
      }
      let destination = SteamDestinationCheckpoint {
         verified,
         acknowledged: saved.map_or(verified, |state| state.acknowledged.max(verified)),
         repair,
      };
      let mut deferred = None;
      if saved != Some(destination) {
         match self
            .ingest
            .save_destination_checkpoint(&mut transaction, destination, context.application_names)
            .await
         {
            Ok(()) => {},
            // The first sales pages may supply the configured AppIDs. Keep
            // this observation private to the poll until resolution succeeds.
            Err(OutboxError::UnresolvedSteamApplication)
               if saved.is_none() && local.is_none() && repair.is_none() =>
            {
               deferred = Some(destination);
            },
            Err(error) => return Err(SteamError::checkpoint_error(error)),
         }
      }
      if repair.is_none() && response.is_ok() && deferred.is_none() {
         self
            .ingest
            .supersede_pending(&mut transaction, verified, None)
            .await
            .map_err(SteamError::Persistence)?;
      }
      transaction
         .commit()
         .await
         .map_err(OutboxError::from)
         .map_err(SteamError::Persistence)?;
      if busy {
         return Err(SteamError::RepairInProgress);
      }
      Ok(DiscoveryCheckpoint {
         local,
         destination: deferred.is_none().then_some(destination),
         deferred,
         coverage,
         plan,
         _repair_guard: repair_guard,
      })
   }

   async fn finalize_financial_data(
      &self,
      context: &ProducerContext<'_>,
      batch: BatchProcessIdentity,
      checkpoint: DiscoveryCheckpoint,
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
            .destination_checkpoint(&mut transaction, context.application_names)
            .await
            .map_err(SteamError::checkpoint_error)?;
         let local = self
            .ingest
            .committed_watermark(&mut transaction)
            .await
            .map_err(SteamError::checkpoint_error)?;
         if local != checkpoint.local || destination != checkpoint.destination {
            return Err(SteamError::StaleCollection);
         }
         let from = destination.map_or(checkpoint.plan.start(), |state| state.verified);
         let coverage = self
            .ingest
            .pending_coverage(&mut transaction, from, context.application_names)
            .await
            .map_err(SteamError::checkpoint_error)?;
         if coverage != checkpoint.coverage {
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
               checkpoint.plan.start(),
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
         let mut checkpoint_update = checkpoint.deferred;
         if let Some(mut state) = destination
            && state.repair.is_some()
         {
            self
               .ingest
               .supersede_pending(&mut transaction, collection.next, Some(batch.id))
               .await
               .map_err(SteamError::Persistence)?;
            state.repair = None;
            checkpoint_update = Some(state);
         }
         if let Some(state) = checkpoint_update {
            self
               .ingest
               .save_destination_checkpoint(&mut transaction, state, context.application_names)
               .await
               .map_err(SteamError::checkpoint_error)?;
         }
         BatchOutcome::Successful
      } else {
         if checkpoint.deferred.is_some() {
            return Err(SteamError::UnrecognizedGame);
         }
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
      let observed = self
         .ingest
         .destination_checkpoint(&mut transaction, context.application_names)
         .await;
      transaction.commit().await.map_err(OutboxError::from)?;

      let result = async {
         let observed = observed.map_err(SteamError::checkpoint_error)?;
         let checkpoint = self
            .discovery_checkpoint(context, batch.id, observed)
            .await?;
         let collection = self
            .collect_financial_data(context, checkpoint.plan)
            .await?;
         self
            .finalize_financial_data(context, batch, checkpoint, collection)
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
      FinancialIngestionPlan,
      MAX_CONCURRENT_DATES,
      SteamClientError,
      SteamDestinationCheckpoint,
      SteamError,
      SteamPendingCoverage,
      collect_changed_dates,
   };

   #[test]
   fn plan_uses_pending_coverage_and_the_highest_required_progress() {
      use FinancialIngestionPlan::{
         Continue,
         Recollect,
      };

      let restored = SteamDestinationCheckpoint {
         verified:     100,
         acknowledged: 100,
         repair:       None,
      };
      for (verified, saved, through, complete, expected) in [
         (90, None, 90, true, Continue { from: 90 }),
         (100, None, 90, true, Continue { from: 100 }),
         (80, None, 90, true, Continue { from: 90 }),
         (80, None, 90, false, Recollect {
            from:             80,
            required_through: 90,
         }),
         (80, Some(restored), 110, true, Recollect {
            from:             80,
            required_through: 110,
         }),
         (80, Some(restored), 90, true, Recollect {
            from:             80,
            required_through: 100,
         }),
         (0, None, 0, true, Continue { from: 0 }),
         (0, Some(restored), 0, true, Recollect {
            from:             0,
            required_through: 100,
         }),
         (u64::MAX - 1, None, u64::MAX, true, Continue {
            from: u64::MAX,
         }),
      ] {
         let coverage = SteamPendingCoverage { through, complete };
         assert_eq!(
            FinancialIngestionPlan::select(verified, saved, coverage),
            expected
         );
      }
   }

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
