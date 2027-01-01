#![expect(
   clippy::tests_outside_test_module,
   reason = "This is an integration test crate."
)]

use std::{
   collections::HashSet,
   env,
   fs,
   path::PathBuf,
   process,
   sync::{
      Arc,
      atomic::{
         AtomicUsize,
         Ordering,
      },
   },
   time::Duration,
};

use async_trait::async_trait;
use meridian_credential_store::{
   CredentialKey,
   CredentialStore,
   SecretString,
};
use meridian_platform::{
   Producer as _,
   ProducerContext,
   ProducerError,
   steam::{
      ChangedDates,
      DestinationWatermarkError,
      SteamClient,
      SteamClientError,
      SteamDestination,
      SteamError,
      SteamSource,
      sales::DetailedSalesPage,
   },
};
use meridian_store::{
   BatchOutcome,
   BatchProcessHandler,
   BatchProcessIdentity,
   BatchProcessType,
   Ingest,
   MessageId,
   Outbox,
   OutboxError,
   Platform,
   SqliteSteamIngest,
   SqliteTransaction,
   SteamDestinationCheckpoint,
   SteamIngest,
   SteamPendingCoverage,
   SteamRepairGuard,
   SteamSalesDate,
};
use tokio::{
   sync::Barrier,
   time::timeout,
};

struct Credentials(SecretString);

impl CredentialStore for Credentials {
   fn get(&self, key: CredentialKey) -> &SecretString {
      assert_eq!(key, CredentialKey::SteamFinancial);
      &self.0
   }
}

struct Destination(Result<Option<u64>, DestinationWatermarkError>);

#[async_trait]
impl SteamDestination for Destination {
   async fn committed_watermark(&self) -> Result<Option<u64>, DestinationWatermarkError> {
      self.0
   }
}

struct FixedWatermark(u64);

#[async_trait]
impl Ingest for FixedWatermark {
   async fn enqueue_messages(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _batch: BatchProcessIdentity,
      _names: &HashSet<String>,
   ) -> Result<Vec<MessageId>, OutboxError> {
      panic!("An unchanged watermark must not enqueue a message")
   }
}

#[async_trait]
impl SteamIngest for FixedWatermark {
   async fn committed_watermark(
      &self,
      _connection: &mut sqlx::SqliteConnection,
   ) -> Result<Option<u64>, OutboxError> {
      Ok(Some(self.0))
   }

   async fn destination_checkpoint(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _application_names: &HashSet<String>,
   ) -> Result<Option<SteamDestinationCheckpoint>, OutboxError> {
      Ok(None)
   }

   async fn save_destination_checkpoint(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _checkpoint: SteamDestinationCheckpoint,
      _application_names: &HashSet<String>,
   ) -> Result<(), OutboxError> {
      panic!("An offline poll must not change the destination checkpoint")
   }

   async fn try_claim_repair(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
   ) -> Result<Option<SteamRepairGuard>, OutboxError> {
      unreachable!("No repair required")
   }

   async fn pending_coverage(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _from: u64,
      _names: &HashSet<String>,
   ) -> Result<SteamPendingCoverage, OutboxError> {
      Ok(SteamPendingCoverage {
         through:  self.0,
         complete: true,
      })
   }

   async fn supersede_pending(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _through: u64,
      _replacement: Option<i64>,
   ) -> Result<(), OutboxError> {
      unreachable!("No verified destination")
   }

   async fn insert_watermark(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _batch_process_id: i64,
      _previous: u64,
      _next: u64,
   ) -> Result<(), OutboxError> {
      panic!("An unchanged watermark must not advance")
   }

   async fn replace_sales_date(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _batch_process_id: i64,
      _sales: &SteamSalesDate,
   ) -> Result<(), OutboxError> {
      panic!("An unchanged watermark must not replace sales")
   }
}

struct Client {
   expected: Option<u64>,
   returned: Option<u64>,
   dates:    &'static [&'static str],
}

#[async_trait]
impl SteamClient for Client {
   async fn get_changed_dates_for_partner(
      &self,
      _key: &SecretString,
      highwatermark: u64,
   ) -> Result<ChangedDates, SteamClientError> {
      assert_eq!(self.expected, Some(highwatermark));
      Ok(ChangedDates {
         dates:                self.dates.iter().copied().map(String::from).collect(),
         result_highwatermark: self.returned.ok_or(SteamClientError::Unavailable)?,
      })
   }

   async fn get_detailed_sales(
      &self,
      _key: &SecretString,
      date: &str,
      highwatermark_id: u64,
   ) -> Result<DetailedSalesPage, SteamClientError> {
      assert!(self.dates.contains(&date));
      assert_eq!(highwatermark_id, 0);
      Ok(DetailedSalesPage::default())
   }
}

fn source(
   destination: Result<Option<u64>, DestinationWatermarkError>,
   expected: Option<u64>,
   returned: Option<u64>,
   dates: &'static [&'static str],
) -> SteamSource {
   SteamSource::builder()
      .client(Box::new(Client {
         expected,
         returned,
         dates,
      }))
      .destination(Box::new(Destination(destination)))
      .ingest(Box::new(SqliteSteamIngest))
      .batch_processes(BatchProcessHandler)
      .build()
}

struct Database(PathBuf);

impl Database {
   #[expect(
      clippy::create_dir,
      reason = "Require a fresh directory for the test database."
   )]
   async fn open(name: &str) -> (Self, Outbox) {
      // SQLite handles can outlive the previous test case on Windows.
      static NEXT_DATABASE: AtomicUsize = AtomicUsize::new(0);
      let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
      let directory = env::temp_dir().join(format!("meridian-steam-{}-{name}-{id}", process::id()));
      fs::create_dir(&directory).unwrap();
      let outbox = Outbox::open_or_create(directory.join("test.db"))
         .await
         .unwrap();
      (Self(directory), outbox)
   }
}

impl Drop for Database {
   fn drop(&mut self) {
      let _ = fs::remove_dir_all(&self.0);
   }
}

async fn checkpoint(outbox: &Outbox, value: &str, outcome: Option<BatchOutcome<'_>>) {
   let mut transaction = outbox.begin_write().await.unwrap();
   let batch = BatchProcessHandler
      .open_batch_process(
         &mut transaction,
         Platform::Steam,
         BatchProcessType::FinancialIngestion,
      )
      .await
      .unwrap();
   sqlx::query(
      "INSERT INTO steam_partner_highwatermark (batch_process_id, previous_value, value) VALUES \
       (?1, '0', ?2)",
   )
   .bind(batch.id)
   .bind(value)
   .execute(&mut *transaction)
   .await
   .unwrap();
   if let Some(outcome) = outcome {
      BatchProcessHandler
         .close_batch_process(&mut transaction, batch.id, outcome)
         .await
         .unwrap();
   }
   transaction.commit().await.unwrap();
}

#[tokio::test]
async fn poll_can_use_an_injected_watermark_without_a_stored_checkpoint() {
   let (_database, outbox) = Database::open("injected").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::new();
   let steam = SteamSource::builder()
      .client(Box::new(Client {
         expected: Some(42),
         returned: Some(42),
         dates:    &[],
      }))
      .destination(Box::new(Destination(Err(
         DestinationWatermarkError::Unavailable,
      ))))
      .ingest(Box::new(FixedWatermark(42)))
      .batch_processes(BatchProcessHandler)
      .build();
   steam
      .poll(ProducerContext::new(&credentials, &outbox, &names))
      .await
      .unwrap();
}

#[tokio::test]
async fn a_complete_chain_allows_collection_and_a_gap_requires_atomic_replacement() {
   type DeliveryRow = (String, String, String, Option<i64>, i64);
   let (database, outbox) = Database::open("chain").await;
   register(&outbox).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   let context = || ProducerContext::new(&credentials, &outbox, &names);
   for (from, end) in [(80, 85), (85, 90), (90, 100)] {
      source(Ok(Some(80)), Some(from), Some(end), &[])
         .poll(context())
         .await
         .unwrap();
   }
   sqlx::query("DELETE FROM mer_outbox_message WHERE outbox_message_id = 2")
      .execute(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
   let result = source(Ok(Some(80)), Some(80), Some(99), &[])
      .poll(context())
      .await;
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::IncompleteRepair {
         steam:            99,
         required_through: 100,
      }))
   ));
   sqlx::query(
      "CREATE TRIGGER reject_replacement BEFORE INSERT ON mer_outbox_message
                BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END",
   )
   .execute(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   let result = source(Ok(Some(80)), Some(80), Some(100), &["2025/05/04"])
      .poll(context())
      .await;
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::Persistence(
         OutboxError::Sqlx(_)
      )))
   ));
   let state: (bool, i64, i64, i64) = sqlx::query_as(
      "SELECT requires_reconciliation,
              (SELECT count(*) FROM steam_collected_date),
              (SELECT count(*) FROM steam_partner_highwatermark),
              (SELECT count(*) FROM mer_outbox_message JOIN mer_delivery_state USING \
       (delivery_state_id)
               WHERE name = 'pending')
       FROM steam_destination_highwatermark",
   )
   .fetch_one(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(state, (true, 0, 3, 2));
   sqlx::query("DROP TRIGGER reject_replacement")
      .execute(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
   drop(outbox);

   let reopened = Outbox::open(database.0.join("test.db")).await.unwrap();
   let context = || ProducerContext::new(&credentials, &reopened, &names);
   let offline = Err(DestinationWatermarkError::Unavailable);
   source(offline, Some(80), Some(100), &[])
      .poll(context())
      .await
      .unwrap();
   let rows: Vec<DeliveryRow> = sqlx::query_as(
      "SELECT w.previous_value, w.value, d.name, m.superseded_by_batch_id, w.batch_process_id
       FROM mer_outbox_message m JOIN mer_delivery_state d USING (delivery_state_id)
       JOIN steam_partner_highwatermark w ON w.batch_process_id = m.source_batch_process_id
       ORDER BY m.outbox_message_id",
   )
   .fetch_all(&mut *reopened.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(rows.len(), 3);
   let replacement = rows[2].4;
   assert_eq!(
      rows[2],
      (
         "80".into(),
         "100".into(),
         "pending".into(),
         None,
         replacement
      )
   );
   for row in &rows[..2] {
      assert_eq!(row.2, "superseded");
      assert_eq!(row.3, Some(replacement));
   }
   source(Ok(Some(80)), Some(100), Some(101), &[])
      .poll(context())
      .await
      .unwrap();
}

#[tokio::test]
async fn a_restore_recollects_even_when_the_original_chain_is_intact() {
   let (_database, outbox) = Database::open("restore").await;
   register(&outbox).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   let context = || ProducerContext::new(&credentials, &outbox, &names);
   source(Ok(Some(80)), Some(80), Some(100), &[])
      .poll(context())
      .await
      .unwrap();
   source(Ok(Some(100)), Some(100), Some(110), &[])
      .poll(context())
      .await
      .unwrap();
   source(Ok(Some(80)), Some(80), Some(110), &[])
      .poll(context())
      .await
      .unwrap();
   source(Ok(Some(80)), Some(110), Some(110), &[])
      .poll(context())
      .await
      .unwrap();
   let state: (String, String, bool, String) = sqlx::query_as(
      "SELECT value, verified_value, requires_reconciliation,
              (SELECT repair_reason FROM steam_partner_highwatermark ORDER BY \
       partner_highwatermark_id DESC LIMIT 1)
       FROM steam_destination_highwatermark",
   )
   .fetch_one(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(
      state,
      (
         "100".into(),
         "80".into(),
         false,
         "destination_regression".into()
      )
   );
}

#[tokio::test]
async fn a_watermark_without_messages_requires_recollection() {
   let (_database, outbox) = Database::open("advance").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   register(&outbox).await;
   let names = HashSet::from([String::from("Synthetic game")]);
   checkpoint(&outbox, "9", Some(BatchOutcome::Successful)).await;
   checkpoint(&outbox, "10", Some(BatchOutcome::Successful)).await;
   checkpoint(&outbox, "999", None).await;
   for (destination, expected, end) in [
      (Ok(Some(8)), 8, 10),
      (Err(DestinationWatermarkError::Unavailable), 10, 10),
      (Ok(Some(12)), 12, 12),
      (Ok(Some(12)), 12, 12),
      (Err(DestinationWatermarkError::Unavailable), 12, 12),
   ] {
      source(destination, Some(expected), Some(end), &[])
         .poll(ProducerContext::new(&credentials, &outbox, &names))
         .await
         .unwrap();
   }
   let counts: (i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM steam_partner_highwatermark),
      (SELECT count(*) FROM mer_outbox_message)",
   )
   .fetch_one(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(counts, (4, 1));
}

#[tokio::test]
async fn a_fresh_installation_can_resume_at_the_destination_and_close_without_changes() {
   let (_database, outbox) = Database::open("equal").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::new();
   let context = ProducerContext::new(&credentials, &outbox, &names);
   source(Ok(Some(42)), Some(42), Some(42), &[])
      .poll(context)
      .await
      .unwrap();
   let batches: Vec<(String, String, bool)> = sqlx::query_as(
      "SELECT t.name, s.name, b.process_end IS NOT NULL FROM mer_batch_process AS b
       JOIN mer_batch_process_type AS t USING (batch_process_type_id)
       JOIN mer_batch_process_status AS s USING (batch_process_status_id)",
   )
   .fetch_all(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(batches, [(
      String::from("financial_ingestion"),
      String::from("successful_no_change"),
      true
   )]);
   assert_eq!(
      SqliteSteamIngest
         .committed_watermark(&mut outbox.connection().await.unwrap())
         .await
         .unwrap(),
      None
   );
}

async fn register(outbox: &Outbox) {
   sqlx::raw_sql(
      "INSERT INTO mer_agent_registration VALUES (1, 'synthetic', \
       '00000000-0000-4000-8000-000000000001');
       INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (42, 'Synthetic game');",
   )
   .execute(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
}

#[tokio::test]
async fn a_checkpoint_without_messages_is_bound_to_the_original_app_ids() {
   let (database, outbox) = Database::open("scope").await;
   register(&outbox).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let original = HashSet::from([String::from("Synthetic game")]);
   source(Ok(Some(80)), Some(80), Some(80), &[])
      .poll(ProducerContext::new(&credentials, &outbox, &original))
      .await
      .unwrap();
   drop(outbox);

   let reopened = Outbox::open(database.0.join("test.db")).await.unwrap();
   sqlx::query(
      "INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (43, 'Another game')",
   )
   .execute(&mut *reopened.connection().await.unwrap())
   .await
   .unwrap();
   let changed = HashSet::from([String::from("Another game")]);
   for destination in [Err(DestinationWatermarkError::Unavailable), Ok(Some(90))] {
      let result = source(destination, None, None, &[])
         .poll(ProducerContext::new(&credentials, &reopened, &changed))
         .await;
      assert!(matches!(
         result,
         Err(ProducerError::Steam(SteamError::ScopeMismatch))
      ));
   }
   let offline = Err(DestinationWatermarkError::Unavailable);
   source(offline, Some(80), Some(80), &[])
      .poll(ProducerContext::new(&credentials, &reopened, &original))
      .await
      .unwrap();
   sqlx::query("UPDATE mer_application SET steam_app_id = 44 WHERE steam_app_id = 42")
      .execute(&mut *reopened.connection().await.unwrap())
      .await
      .unwrap();
   let result = source(offline, None, None, &[])
      .poll(ProducerContext::new(&credentials, &reopened, &original))
      .await;
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::ScopeMismatch))
   ));
}

#[tokio::test]
async fn offline_local_progress_also_requires_the_original_selection() {
   let (_database, outbox) = Database::open("local-scope").await;
   register(&outbox).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let original = HashSet::from([String::from("Synthetic game")]);
   source(Ok(Some(80)), Some(80), Some(85), &[])
      .poll(ProducerContext::new(&credentials, &outbox, &original))
      .await
      .unwrap();
   sqlx::raw_sql(
      "DELETE FROM steam_destination_highwatermark;
                  INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (43, 'Another \
       game');",
   )
   .execute(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   let changed = HashSet::from([String::from("Another game")]);
   let offline = Err(DestinationWatermarkError::Unavailable);
   let result = source(offline, None, None, &[])
      .poll(ProducerContext::new(&credentials, &outbox, &changed))
      .await;
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::ScopeMismatch))
   ));
   source(offline, Some(85), Some(86), &[])
      .poll(ProducerContext::new(&credentials, &outbox, &original))
      .await
      .unwrap();
}

#[tokio::test]
async fn a_verified_destination_floor_survives_reopen_with_or_without_local_collection() {
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   for local in [None, Some(10_u64)] {
      let (database, outbox) = Database::open("offline").await;
      register(&outbox).await;
      if let Some(value) = local {
         checkpoint(&outbox, &value.to_string(), Some(BatchOutcome::Successful)).await;
      }
      source(Ok(Some(12)), Some(12), Some(12), &[])
         .poll(ProducerContext::new(&credentials, &outbox, &names))
         .await
         .unwrap();
      drop(outbox);

      let reopened = Outbox::open(database.0.join("test.db")).await.unwrap();
      assert_eq!(
         SqliteSteamIngest
            .committed_watermark(&mut reopened.connection().await.unwrap())
            .await
            .unwrap(),
         local
      );
      source(
         Err(DestinationWatermarkError::Unavailable),
         Some(12),
         Some(13),
         &["2025/05/04"],
      )
      .poll(ProducerContext::new(&credentials, &reopened, &names))
      .await
      .unwrap();
      let ranges: Vec<(i64, i64)> = sqlx::query_as(
         "SELECT json_extract(payload, '$.payload.steam_financials.previous_highwatermark'),
                 json_extract(payload, '$.payload.steam_financials.highwatermark')
          FROM mer_outbox_message",
      )
      .fetch_all(&mut *reopened.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(ranges, [(12, 13)]);
   }
}

async fn assert_failed_repair(steam: SteamSource, context: ProducerContext<'_>) {
   assert!(matches!(
      steam.poll(context).await,
      Err(ProducerError::Steam(SteamError::Client(
         SteamClientError::Unavailable
      )))
   ));
}

async fn assert_regression(steam: SteamSource, context: ProducerContext<'_>) {
   assert!(matches!(
      steam.poll(context).await,
      Err(ProducerError::Steam(SteamError::Destination(
         DestinationWatermarkError::Regression
      )))
   ));
}

#[tokio::test]
async fn failed_repair_survives_offline_reopen_until_reverified() {
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   for (reply, restored) in [(Some(9), 12), (None, 14)] {
      let (database, outbox) = Database::open("regression").await;
      register(&outbox).await;
      let context = || ProducerContext::new(&credentials, &outbox, &names);
      source(Ok(Some(12)), Some(12), Some(12), &[])
         .poll(context())
         .await
         .unwrap();
      assert_failed_repair(
         source(Ok(reply), Some(reply.unwrap_or_default()), None, &[]),
         context(),
      )
      .await;
      drop(outbox);

      let reopened = Outbox::open(database.0.join("test.db")).await.unwrap();
      let context = || ProducerContext::new(&credentials, &reopened, &names);
      assert_failed_repair(
         source(
            Err(DestinationWatermarkError::Unavailable),
            Some(reply.unwrap_or_default()),
            None,
            &[],
         ),
         context(),
      )
      .await;
      let state: (String, bool, i64, i64, i64, i64) = sqlx::query_as(
         "SELECT value, requires_reconciliation,
                 (SELECT count(*) FROM steam_partner_highwatermark),
                 (SELECT count(*) FROM steam_collected_date),
                 (SELECT count(*) FROM mer_outbox_message),
                 (SELECT count(*) FROM mer_error
                  WHERE error_code = 'STEAM_SERVICE_UNAVAILABLE')
          FROM steam_destination_highwatermark",
      )
      .fetch_one(&mut *reopened.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(state, (String::from("12"), true, 0, 0, 0, 2));

      source(Ok(Some(restored)), Some(restored), Some(restored), &[])
         .poll(context())
         .await
         .unwrap();
      source(
         Err(DestinationWatermarkError::Unavailable),
         Some(restored),
         Some(restored + 1),
         &[],
      )
      .poll(context())
      .await
      .unwrap();
      let previous: Vec<String> =
         sqlx::query_scalar("SELECT previous_value FROM steam_partner_highwatermark")
            .fetch_all(&mut *reopened.connection().await.unwrap())
            .await
            .unwrap();
      assert_eq!(previous, [restored.to_string()]);
   }
}

#[tokio::test]
async fn regression_preserves_pending_messages_and_local_progress_can_lead() {
   let (_database, outbox) = Database::open("pending").await;
   register(&outbox).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   let context = || ProducerContext::new(&credentials, &outbox, &names);
   source(Ok(Some(12)), Some(12), Some(13), &["2025/05/04"])
      .poll(context())
      .await
      .unwrap();
   let pending = "SELECT payload FROM mer_outbox_message ORDER BY outbox_message_id";
   let original: String = sqlx::query_scalar(pending)
      .fetch_one(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
   assert_failed_repair(source(Ok(None), Some(0), None, &[]), context()).await;
   assert_failed_repair(source(Ok(Some(11)), Some(11), None, &[]), context()).await;
   let messages: Vec<String> = sqlx::query_scalar(pending)
      .fetch_all(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
   assert_eq!(messages, [original]);
   source(Ok(Some(12)), Some(13), Some(14), &[])
      .poll(context())
      .await
      .unwrap();
}

struct DelayedDestination(Arc<Barrier>);

#[async_trait]
impl SteamDestination for DelayedDestination {
   async fn committed_watermark(&self) -> Result<Option<u64>, DestinationWatermarkError> {
      let reply = Ok(Some(12));
      self.0.wait().await;
      self.0.wait().await;
      reply
   }
}

#[tokio::test]
async fn a_delayed_destination_reply_cannot_clear_a_newer_regression() {
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   for already_blocked in [false, true] {
      let (_database, outbox) = Database::open("delayed-reply").await;
      register(&outbox).await;
      let context = || ProducerContext::new(&credentials, &outbox, &names);
      source(Ok(Some(12)), Some(12), Some(12), &[])
         .poll(context())
         .await
         .unwrap();
      if already_blocked {
         assert_failed_repair(source(Ok(None), Some(0), None, &[]), context()).await;
      }
      let pause = Arc::new(Barrier::new(2));
      let late = SteamSource::builder()
         .client(Box::new(Client {
            expected: Some(12),
            returned: Some(13),
            dates:    &[],
         }))
         .destination(Box::new(DelayedDestination(Arc::clone(&pause))))
         .ingest(Box::new(SqliteSteamIngest))
         .batch_processes(BatchProcessHandler)
         .build();
      timeout(Duration::from_secs(5), async {
         tokio::join!(assert_regression(late, context()), async {
            pause.wait().await;
            assert_failed_repair(source(Ok(Some(9)), Some(9), None, &[]), context()).await;
            pause.wait().await;
         });
      })
      .await
      .unwrap();
      assert_failed_repair(
         source(
            Err(DestinationWatermarkError::Unavailable),
            Some(9),
            None,
            &[],
         ),
         context(),
      )
      .await;
      let state: (String, bool, i64, i64) = sqlx::query_as(
         "SELECT value, requires_reconciliation,
                 (SELECT count(*) FROM steam_partner_highwatermark),
                 (SELECT count(*) FROM mer_outbox_message)
          FROM steam_destination_highwatermark",
      )
      .fetch_one(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(state, (String::from("12"), true, 0, 0));
      source(Ok(Some(12)), Some(12), Some(13), &[])
         .poll(context())
         .await
         .unwrap();
      let resumed: (bool, i64) = sqlx::query_as(
         "SELECT requires_reconciliation, (SELECT count(*) FROM mer_outbox_message)
          FROM steam_destination_highwatermark",
      )
      .fetch_one(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(resumed, (false, 1));
   }
}

struct OverlappingClient {
   pause: Option<Arc<Barrier>>,
   next:  u64,
}

#[async_trait]
impl SteamClient for OverlappingClient {
   async fn get_changed_dates_for_partner(
      &self,
      _key: &SecretString,
      highwatermark: u64,
   ) -> Result<ChangedDates, SteamClientError> {
      assert_eq!(highwatermark, 10);
      if let Some(ref pause) = self.pause {
         pause.wait().await;
         pause.wait().await;
      }
      Ok(ChangedDates {
         dates:                vec![String::from("2025/05/04")],
         result_highwatermark: self.next,
      })
   }

   async fn get_detailed_sales(
      &self,
      _key: &SecretString,
      date: &str,
      highwatermark_id: u64,
   ) -> Result<DetailedSalesPage, SteamClientError> {
      assert_eq!(date, "2025/05/04");
      if highwatermark_id == 1 {
         return Ok(DetailedSalesPage {
            max_id: 1,
            ..DetailedSalesPage::default()
         });
      }
      let page = format!(
         r#"{{"max_id":1,"app_info":[{{"appid":42,"app_name":"Synthetic game"}}],
         "results":[{{"partnerid":7,"date":"2025/05/04",
         "line_item_type":"MicroTxn","appid":42,"gross_units_sold":{}}}]}}"#,
         self.next,
      );
      Ok(reqwest::Response::from(http::Response::new(page))
         .json()
         .await
         .unwrap())
   }
}

fn overlapping_source(pause: Option<Arc<Barrier>>, next: u64) -> SteamSource {
   SteamSource::builder()
      .client(Box::new(OverlappingClient { pause, next }))
      .destination(Box::new(Destination(Ok(Some(10)))))
      .ingest(Box::new(SqliteSteamIngest))
      .batch_processes(BatchProcessHandler)
      .build()
}

#[tokio::test]
async fn a_fresh_collection_can_resolve_its_checkpoint_scope_from_sales() {
   let (_database, outbox) = Database::open("first-sales").await;
   register(&outbox).await;
   sqlx::query("DELETE FROM mer_application")
      .execute(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   overlapping_source(None, 12)
      .poll(ProducerContext::new(&credentials, &outbox, &names))
      .await
      .unwrap();
   let ids: String =
      sqlx::query_scalar("SELECT application_ids FROM steam_destination_highwatermark")
         .fetch_one(&mut *outbox.connection().await.unwrap())
         .await
         .unwrap();
   assert_eq!(ids, r#"["42"]"#);
}

#[tokio::test]
async fn a_live_repair_cannot_be_displaced_and_cancellation_releases_ownership() {
   for cancel in [false, true] {
      let (database, outbox) = Database::open("repair-owner").await;
      register(&outbox).await;
      let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
      let names = HashSet::from([String::from("Synthetic game")]);
      checkpoint(&outbox, "12", Some(BatchOutcome::Successful)).await;
      let other = Outbox::open(database.0.join("test.db")).await.unwrap();
      let pause = Arc::new(Barrier::new(2));
      let owner = overlapping_source(Some(Arc::clone(&pause)), 15);
      timeout(Duration::from_secs(5), async {
         let mut poll = Box::pin(owner.poll(ProducerContext::new(&credentials, &outbox, &names)));
         tokio::select! {
            _ = pause.wait() => {},
            result = &mut poll => panic!("Repair finished before reaching Steam: {result:?}"),
         }
         for reply in [Ok(Some(10)), Err(DestinationWatermarkError::Unavailable)] {
            let result = source(reply, None, None, &[])
               .poll(ProducerContext::new(&credentials, &other, &names))
               .await;
            assert!(matches!(
               result,
               Err(ProducerError::Steam(SteamError::RepairInProgress))
            ));
         }
         if cancel {
            drop(poll);
            let reopened = Outbox::open(database.0.join("test.db")).await.unwrap();
            source(
               Err(DestinationWatermarkError::Unavailable),
               Some(10),
               Some(15),
               &[],
            )
            .poll(ProducerContext::new(&credentials, &reopened, &names))
            .await
            .unwrap();
         } else {
            let (result, _) = tokio::join!(poll, pause.wait());
            result.unwrap();
         }
      })
      .await
      .unwrap();
      let state: (bool, i64) = sqlx::query_as(
         "SELECT requires_reconciliation, (SELECT count(*) FROM mer_outbox_message)
          FROM steam_destination_highwatermark",
      )
      .fetch_one(&mut *other.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(state, (false, 1));
   }
}

#[tokio::test]
async fn a_changed_destination_invalidates_an_in_flight_repair() {
   let (_database, outbox) = Database::open("repair-moved").await;
   register(&outbox).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   let context = || ProducerContext::new(&credentials, &outbox, &names);
   checkpoint(&outbox, "12", Some(BatchOutcome::Successful)).await;
   let pause = Arc::new(Barrier::new(2));
   let owner = overlapping_source(Some(Arc::clone(&pause)), 15);
   let (result, ()) = timeout(Duration::from_secs(5), async {
      tokio::join!(owner.poll(context()), async {
         pause.wait().await;
         let competing = source(Ok(Some(11)), None, None, &[]).poll(context()).await;
         assert!(matches!(
            competing,
            Err(ProducerError::Steam(SteamError::RepairInProgress))
         ));
         pause.wait().await;
      })
   })
   .await
   .unwrap();
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::StaleCollection))
   ));
   source(
      Err(DestinationWatermarkError::Unavailable),
      Some(11),
      Some(12),
      &[],
   )
   .poll(context())
   .await
   .unwrap();
}

async fn assert_stale_poll(outbox: &Outbox, winner: SteamSource, late_end: u64) {
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   register(outbox).await;
   checkpoint(outbox, "10", Some(BatchOutcome::Successful)).await;
   let pause = Arc::new(Barrier::new(2));
   let late = overlapping_source(Some(Arc::clone(&pause)), late_end);
   let context = || ProducerContext::new(&credentials, outbox, &names);
   let (result, ()) = timeout(Duration::from_secs(5), async {
      tokio::join!(late.poll(context()), async {
         pause.wait().await;
         winner.poll(context()).await.unwrap();
         pause.wait().await;
      })
   })
   .await
   .unwrap();
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::StaleCollection))
   ));
}

#[tokio::test]
async fn a_regression_blocks_in_flight_writes_even_when_local_progress_still_leads() {
   let (_database, outbox) = Database::open("overlap-regression").await;
   register(&outbox).await;
   checkpoint(&outbox, "10", Some(BatchOutcome::Successful)).await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Synthetic game")]);
   let context = || ProducerContext::new(&credentials, &outbox, &names);
   let pause = Arc::new(Barrier::new(2));
   let late = overlapping_source(Some(Arc::clone(&pause)), 13);
   timeout(Duration::from_secs(5), async {
      tokio::join!(
         async {
            assert!(matches!(
               late.poll(context()).await,
               Err(ProducerError::Steam(SteamError::StaleCollection))
            ));
         },
         async {
            pause.wait().await;
            assert_failed_repair(source(Ok(Some(9)), Some(9), None, &[]), context()).await;
            assert_failed_repair(source(Ok(Some(8)), Some(8), None, &[]), context()).await;
            pause.wait().await;
         }
      );
   })
   .await
   .unwrap();
   let counts: (i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM mer_outbox_message),
              (SELECT count(*) FROM steam_collected_date)",
   )
   .fetch_one(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(counts, (0, 0));
}

#[tokio::test]
async fn a_newer_destination_observation_alone_invalidates_an_in_flight_collection() {
   let (_database, outbox) = Database::open("overlap-ack").await;
   let observation = source(Ok(Some(12)), Some(12), Some(12), &[]);
   assert_stale_poll(&outbox, observation, 13).await;
   let mut connection = outbox.connection().await.unwrap();
   assert_eq!(
      SqliteSteamIngest
         .committed_watermark(&mut connection)
         .await
         .unwrap(),
      Some(10)
   );
   let counts: (i64, i64, String) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM mer_outbox_message),
              (SELECT count(*) FROM steam_collected_date),
              value FROM steam_destination_highwatermark",
   )
   .fetch_one(&mut *connection)
   .await
   .unwrap();
   assert_eq!(counts, (0, 0, String::from("12")));
}

#[tokio::test]
async fn stale_polls_cannot_overwrite_a_winner_even_when_their_end_is_higher() {
   for late_end in [11, 13] {
      let (_database, outbox) = Database::open("overlap").await;
      let winner = overlapping_source(None, 12);
      assert_stale_poll(&outbox, winner, late_end).await;
      let mut connection = outbox.connection().await.unwrap();
      assert_eq!(
         SqliteSteamIngest
            .committed_watermark(&mut connection)
            .await
            .unwrap(),
         Some(12)
      );
      let rows: Vec<(i64, i64, i64)> = sqlx::query_as(
         "SELECT s.gross_units_sold,
                 json_extract(m.payload, '$.payload.steam_financials.previous_highwatermark'),
                 json_extract(m.payload, '$.payload.steam_financials.highwatermark')
          FROM steam_detailed_sales_result s JOIN mer_outbox_message m
            ON m.source_batch_process_id = s.batch_process_id",
      )
      .fetch_all(&mut *connection)
      .await
      .unwrap();
      assert_eq!(rows, [(12, 10, 12)]);
      let counts: (i64, i64, i64) = sqlx::query_as(
         "SELECT (SELECT count(*) FROM mer_outbox_message),
                 (SELECT count(*) FROM steam_collected_date),
                 (SELECT count(*) FROM mer_error WHERE error_code = 'STEAM_STALE_COLLECTION')",
      )
      .fetch_one(&mut *connection)
      .await
      .unwrap();
      assert_eq!(counts, (1, 1, 1));
   }
}

#[tokio::test]
async fn changed_dates_commit_with_the_checkpoint_and_outbox() {
   let (_database, outbox) = Database::open("multiple-dates").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   register(&outbox).await;
   let names = HashSet::from([String::from("Synthetic game")]);
   checkpoint(&outbox, "42", Some(BatchOutcome::Successful)).await;
   let dates = &[
      "2025/05/04",
      "2025/05/05",
      "2025/05/06",
      "2025/05/07",
      "2025/05/08",
   ];
   source(Ok(Some(44)), Some(44), Some(u64::MAX), dates)
      .poll(ProducerContext::new(&credentials, &outbox, &names))
      .await
      .unwrap();
   let mut connection = outbox.connection().await.unwrap();
   let counts: (i64, i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM mer_batch_process),
              (SELECT count(*) FROM steam_partner_highwatermark),
              (SELECT count(*) FROM mer_outbox_message)",
   )
   .fetch_one(&mut *connection)
   .await
   .unwrap();
   assert_eq!(counts, (2, 2, 1));
   let (previous, dates, clears): (String, i64, i64) = sqlx::query_as(
      "SELECT w.previous_value, (SELECT count(*) FROM steam_collected_date
                                   WHERE batch_process_id = w.batch_process_id),
              json_array_length(m.payload, '$.payload.steam_financials.applications[0].dates')
       FROM steam_partner_highwatermark w JOIN mer_outbox_message m
         ON w.batch_process_id = m.source_batch_process_id",
   )
   .fetch_one(&mut *connection)
   .await
   .unwrap();
   assert_eq!((previous.as_str(), dates, clears), ("44", 5, 5));
   assert_eq!(
      SqliteSteamIngest
         .committed_watermark(&mut connection)
         .await
         .unwrap(),
      Some(u64::MAX)
   );
}

#[tokio::test]
async fn unresolved_scope_rolls_back_date_replacement_and_fails_the_batch() {
   let (_database, outbox) = Database::open("unresolved").await;
   register(&outbox).await;
   checkpoint(&outbox, "42", Some(BatchOutcome::Successful)).await;
   sqlx::query(
      "INSERT INTO steam_detailed_sales_result (application_id, batch_process_id, date)
                VALUES (1, 1, '2025-05-04')",
   )
   .execute(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::from([String::from("Unknown game")]);
   let result = source(Ok(Some(42)), Some(42), Some(43), &["2025/05/04"])
      .poll(ProducerContext::new(&credentials, &outbox, &names))
      .await;
   assert!(matches!(
      result,
      Err(ProducerError::Steam(SteamError::UnrecognizedGame))
   ));
   let state: (i64, i64, i64, i64, String) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM steam_collected_date),
              (SELECT count(*) FROM steam_partner_highwatermark),
              (SELECT count(*) FROM mer_outbox_message),
              (SELECT count(*) FROM steam_detailed_sales_result WHERE batch_process_id = 1),
              e.error_code FROM mer_batch_process_error JOIN mer_error e USING (error_id)
       WHERE batch_process_id = 2",
   )
   .fetch_one(&mut *outbox.connection().await.unwrap())
   .await
   .unwrap();
   assert_eq!(state, (0, 1, 0, 1, String::from("STEAM_UNRECOGNIZED_GAME")));
}

#[tokio::test]
async fn failures_end_the_batch_and_link_a_safe_error_without_advancing() {
   let (_database, outbox) = Database::open("failure").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let names = HashSet::new();
   for (local, steam, code) in [
      (
         None,
         source(Err(DestinationWatermarkError::Unavailable), None, None, &[]),
         "DESTINATION_WATERMARK_UNAVAILABLE",
      ),
      (
         None,
         source(Ok(None), Some(0), Some(10), &["2025/05/04"]),
         "STEAM_AGENT_NOT_REGISTERED",
      ),
      (
         None,
         source(Ok(None), Some(0), Some(u64::MAX), &[]),
         "STEAM_AGENT_NOT_REGISTERED",
      ),
      (
         None,
         source(Ok(None), Some(0), None, &[]),
         "STEAM_SERVICE_UNAVAILABLE",
      ),
      (
         None,
         source(Ok(Some(12)), Some(12), Some(11), &[]),
         "STEAM_WATERMARK_REGRESSION",
      ),
      (
         None,
         source(Ok(Some(12)), Some(12), Some(12), &["2025/04/28"]),
         "STEAM_INVALID_RESPONSE",
      ),
      (
         Some("10"),
         source(Err(DestinationWatermarkError::Invalid), None, None, &[]),
         "DESTINATION_WATERMARK_INVALID",
      ),
      (
         Some("SYNTHETIC_INVALID"),
         source(Ok(Some(12)), None, None, &[]),
         "STEAM_LOCAL_WATERMARK_FAILED",
      ),
   ] {
      if let Some(value) = local {
         checkpoint(&outbox, value, Some(BatchOutcome::Successful)).await;
      }
      let context = ProducerContext::new(&credentials, &outbox, &names);
      let error = steam.poll(context).await.unwrap_err();
      assert!(matches!(error, ProducerError::Steam(_)));
      if code == "STEAM_AGENT_NOT_REGISTERED" {
         assert!(matches!(
            error,
            ProducerError::Steam(SteamError::Persistence(OutboxError::AgentNotRegistered))
         ));
      }
      let (stored, message): (String, String) = sqlx::query_as(
         "SELECT e.error_code, e.message FROM mer_batch_process AS b
          JOIN mer_batch_process_status AS s USING (batch_process_status_id)
          JOIN mer_batch_process_error AS link USING (batch_process_id)
          JOIN mer_batch_process_error_status AS es USING (batch_process_error_status_id)
          JOIN mer_error AS e USING (error_id)
          WHERE s.name = 'failed' AND es.name = 'open' AND b.process_end IS NOT NULL
            AND link.created_date IS NOT NULL AND link.cleared_date IS NULL
            AND b.batch_process_id = (SELECT MAX(batch_process_id) FROM mer_batch_process)
            AND NOT EXISTS (SELECT 1 FROM steam_partner_highwatermark
                            WHERE batch_process_id = b.batch_process_id)",
      )
      .fetch_one(&mut *outbox.connection().await.unwrap())
      .await
      .unwrap();
      assert_eq!(stored, code);
      assert_eq!(message, error.to_string());
      assert!(!message.contains("SYNTHETIC"));
   }
}
