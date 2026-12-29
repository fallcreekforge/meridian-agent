#![expect(
   clippy::tests_outside_test_module,
   reason = "This is an integration test crate."
)]

use std::{
   env,
   fs,
   path::PathBuf,
   process,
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
   },
};
use meridian_store::{
   BatchOutcome,
   BatchProcessHandler,
   BatchProcessType,
   Ingest,
   MessageId,
   Outbox,
   OutboxError,
   Platform,
   SqliteSteamIngest,
   SqliteTransaction,
   SteamIngest,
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
   async fn enqueue_message(
      &self,
      _transaction: &mut SqliteTransaction<'_>,
      _source_batch_process_id: i64,
   ) -> Result<MessageId, OutboxError> {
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
      let directory = env::temp_dir().join(format!("meridian-steam-{}-{name}", process::id()));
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
   sqlx::query("INSERT INTO steam_partner_highwatermark (batch_process_id, value) VALUES (?1, ?2)")
      .bind(batch)
      .bind(value)
      .execute(&mut *transaction)
      .await
      .unwrap();
   if let Some(outcome) = outcome {
      BatchProcessHandler
         .close_batch_process(&mut transaction, batch, outcome)
         .await
         .unwrap();
   }
   transaction.commit().await.unwrap();
}

#[tokio::test]
async fn poll_can_use_an_injected_watermark_without_a_stored_checkpoint() {
   let (_database, outbox) = Database::open("injected").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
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
      .poll(ProducerContext::new(&credentials, &outbox))
      .await
      .unwrap();
}

#[tokio::test]
async fn poll_uses_the_greatest_committed_watermark_without_advancing_it() {
   let (_database, outbox) = Database::open("advance").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   checkpoint(&outbox, "9", Some(BatchOutcome::Successful)).await;
   checkpoint(&outbox, "10", Some(BatchOutcome::Successful)).await;
   checkpoint(&outbox, "999", None).await;
   for (destination, expected) in [
      (Ok(Some(12)), 12),
      (Ok(Some(8)), 10),
      (Ok(None), 10),
      (Err(DestinationWatermarkError::Unavailable), 10),
   ] {
      source(destination, Some(expected), Some(expected), &[])
         .poll(ProducerContext::new(&credentials, &outbox))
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
   assert_eq!(counts, (3, 0));
}

#[tokio::test]
async fn a_fresh_installation_can_resume_at_the_destination_and_close_without_changes() {
   let (_database, outbox) = Database::open("equal").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   let context = ProducerContext::new(&credentials, &outbox);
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

#[tokio::test]
async fn failures_end_the_batch_and_link_a_safe_error_without_advancing() {
   let (_database, outbox) = Database::open("failure").await;
   let credentials = Credentials(SecretString::from("SYNTHETIC_KEY"));
   for (local, steam, code) in [
      (
         None,
         source(Ok(None), Some(0), Some(10), &["2025/05/04"]),
         "STEAM_COLLECTION_UNAVAILABLE",
      ),
      (
         None,
         source(Ok(None), Some(0), Some(u64::MAX), &[]),
         "STEAM_COLLECTION_UNAVAILABLE",
      ),
      (
         None,
         source(Err(DestinationWatermarkError::Unavailable), None, None, &[]),
         "DESTINATION_WATERMARK_UNAVAILABLE",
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
         source(Ok(None), Some(0), Some(0), &["2025/04/28"]),
         "STEAM_INVALID_RESPONSE",
      ),
      (
         Some("10"),
         source(Err(DestinationWatermarkError::Invalid), None, None, &[]),
         "DESTINATION_WATERMARK_INVALID",
      ),
      (
         Some("SYNTHETIC_INVALID"),
         source(Ok(None), None, None, &[]),
         "STEAM_LOCAL_WATERMARK_FAILED",
      ),
   ] {
      if let Some(value) = local {
         checkpoint(&outbox, value, Some(BatchOutcome::Successful)).await;
      }
      let context = ProducerContext::new(&credentials, &outbox);
      let error = steam.poll(context).await.unwrap_err();
      assert!(matches!(error, ProducerError::Steam(_)));
      if code == "STEAM_COLLECTION_UNAVAILABLE" {
         assert!(matches!(
            error,
            ProducerError::Steam(SteamError::CollectionUnavailable)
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
