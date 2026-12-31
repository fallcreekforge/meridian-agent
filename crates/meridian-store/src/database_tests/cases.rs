use std::{
   collections::HashSet,
   fs,
   time::Duration,
};

use sqlx::error::DatabaseError;
use tokio::time::timeout;
use uuid::Uuid;

use super::support::TestDatabase;
use crate::{
   AgentRegistration,
   BatchOutcome,
   BatchProcessError,
   BatchProcessHandler,
   BatchProcessType,
   Ingest as _,
   Outbox,
   OutboxError,
   Platform,
   SqliteSteamIngest,
   SteamIngest as _,
   StudioId,
};

#[tokio::test]
async fn database_paths_are_used_literally() {
   let database = TestDatabase::new();
   let outbox = Outbox::open(&database.path)
      .await
      .expect("open the literal filesystem path");
   let (_, _, filename): (i64, String, String) = sqlx::query_as("PRAGMA database_list")
      .fetch_one(&outbox.pool)
      .await
      .unwrap();
   assert_eq!(
      fs::canonicalize(filename).unwrap(),
      fs::canonicalize(&database.path).unwrap()
   );
   outbox.pool.close().await;
}

#[tokio::test]
async fn committed_related_rows_survive_reopening_the_database() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let mut transaction = outbox.pool.begin().await.unwrap();
   sqlx::query("INSERT INTO test_parent (id, name) VALUES (1, 'synthetic parent')")
      .execute(&mut *transaction)
      .await
      .unwrap();
   sqlx::query("INSERT INTO test_child (id, parent_id) VALUES (1, 1)")
      .execute(&mut *transaction)
      .await
      .unwrap();
   transaction.commit().await.unwrap();
   outbox.pool.close().await;

   let reopened = Outbox::open(&database.path).await.unwrap();
   let name: String = sqlx::query_scalar(
      "SELECT name FROM test_parent JOIN test_child ON test_parent.id = test_child.parent_id",
   )
   .fetch_one(&reopened.pool)
   .await
   .unwrap();
   assert_eq!(name, "synthetic parent");
   reopened.pool.close().await;
}

#[tokio::test]
async fn pooled_connections_enforce_foreign_keys() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let first = outbox.connection().await.unwrap();
   let second = outbox.connection().await.unwrap();
   for mut connection in [first, second] {
      let error = sqlx::query("INSERT INTO test_child (id, parent_id) VALUES (1, 99)")
         .execute(&mut *connection)
         .await
         .expect_err("orphan rows must be rejected");
      assert!(
         error
            .as_database_error()
            .is_some_and(DatabaseError::is_foreign_key_violation)
      );
   }
   outbox.pool.close().await;
}

#[tokio::test]
async fn rollback_after_a_constraint_failure_leaves_no_partial_rows() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   outbox
      .register_agent(&AgentRegistration {
         studio_id: StudioId::new("synthetic_studio"),
         agent_id:  Uuid::from_u128(1).into(),
      })
      .await
      .unwrap();
   let mut occupied_connections = Vec::new();
   for _ in 1..outbox.pool.options().get_max_connections() {
      occupied_connections.push(outbox.connection().await.unwrap());
   }

   timeout(Duration::from_secs(5), async {
      let mut transaction = outbox.begin_write().await.unwrap();
      let batches = BatchProcessHandler;
      let batch = batches
         .open_batch_process(
            &mut transaction,
            Platform::Steam,
            BatchProcessType::FinancialIngestion,
         )
         .await
         .unwrap();
      sqlx::query("INSERT INTO test_parent (id, name) VALUES (1, 'synthetic parent')")
         .execute(&mut *transaction)
         .await
         .unwrap();
      sqlx::query("INSERT INTO mer_application (steam_app_id, steam_app_name) VALUES (42, 'Test')")
         .execute(&mut *transaction)
         .await
         .unwrap();
      SqliteSteamIngest
         .insert_watermark(&mut transaction, batch.id, 0, 1)
         .await
         .unwrap();
      SqliteSteamIngest
         .enqueue_messages(
            &mut transaction,
            batch,
            &HashSet::from([String::from("Test")]),
         )
         .await
         .unwrap();
      batches
         .close_batch_process(&mut transaction, batch.id, BatchOutcome::Successful)
         .await
         .unwrap();
      sqlx::query("INSERT INTO test_child (id, parent_id) VALUES (1, 99)")
         .execute(&mut *transaction)
         .await
         .expect_err("the orphan write must fail");
      transaction.rollback().await.unwrap();
   })
   .await
   .expect("batch, ad-hoc SQL, and enqueue should share one pooled connection");
   drop(occupied_connections);

   let counts: (i64, i64, i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM test_parent),
              (SELECT count(*) FROM test_child),
              (SELECT count(*) FROM mer_batch_process),
              (SELECT count(*) FROM mer_outbox_message)",
   )
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(counts, (0, 0, 0, 0));
   outbox.pool.close().await;
}

#[tokio::test]
async fn opening_an_unavailable_database_returns_a_storage_error() {
   let database = TestDatabase::new();
   let result = Outbox::open(database.directory.join("missing/meridian.db")).await;
   assert!(matches!(result, Err(OutboxError::Sqlx(_))));
}

#[tokio::test]
async fn batch_uuids_survive_close_and_reopen() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let mut transaction = outbox.begin_write().await.unwrap();
   let mut batches = Vec::new();
   for process_type in [
      BatchProcessType::FinancialIngestion,
      BatchProcessType::WishlistIngestion,
      BatchProcessType::Dispatch,
   ] {
      let batch = BatchProcessHandler
         .open_batch_process(&mut transaction, Platform::Steam, process_type)
         .await
         .unwrap();
      assert_eq!(batch.uuid.get_version(), Some(uuid::Version::Random));
      batches.push(batch);
   }
   transaction.commit().await.unwrap();
   for batch in &batches {
      close_batch(&outbox, batch.id).await.unwrap();
   }
   outbox.pool.close().await;

   let reopened = Outbox::open(&database.path).await.unwrap();
   for batch in batches {
      let bytes: Vec<u8> = sqlx::query_scalar(
         "SELECT batch_process_uuid FROM mer_batch_process
          WHERE batch_process_id = ?1 AND process_end IS NOT NULL",
      )
      .bind(batch.id)
      .fetch_one(&reopened.pool)
      .await
      .unwrap();
      assert_eq!(Uuid::from_slice(&bytes).unwrap(), batch.uuid);
   }
   reopened.pool.close().await;
}

#[tokio::test]
async fn batch_uuids_must_be_unique_16_byte_blobs() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let first = open_batch(&outbox, BatchProcessType::FinancialIngestion).await;
   let second = open_batch(&outbox, BatchProcessType::FinancialIngestion).await;
   let duplicate = sqlx::query(
      "UPDATE mer_batch_process SET batch_process_uuid =
         (SELECT batch_process_uuid FROM mer_batch_process WHERE batch_process_id = ?1)
       WHERE batch_process_id = ?2",
   )
   .bind(first)
   .bind(second)
   .execute(&outbox.pool)
   .await
   .unwrap_err();
   assert!(duplicate.as_database_error().unwrap().is_unique_violation());
   for statement in [
      "UPDATE mer_batch_process SET batch_process_uuid = NULL WHERE batch_process_id = ?1",
      "UPDATE mer_batch_process SET batch_process_uuid = zeroblob(15) WHERE batch_process_id = ?1",
      "UPDATE mer_batch_process SET batch_process_uuid = '0123456789abcdef' WHERE \
       batch_process_id = ?1",
   ] {
      sqlx::query(statement)
         .bind(first)
         .execute(&outbox.pool)
         .await
         .unwrap_err();
   }
   outbox.pool.close().await;
}

#[tokio::test]
async fn batches_open_and_close_independently() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let (first, second) = tokio::join!(
      open_batch(&outbox, BatchProcessType::FinancialIngestion),
      open_batch(&outbox, BatchProcessType::Dispatch),
   );
   assert_ne!(first, second);
   let counts: (i64, i64, i64) = sqlx::query_as(
      "SELECT
          (SELECT COUNT(*) FROM mer_platform WHERE name = 'steam'),
          (SELECT COUNT(*) FROM mer_batch_process_type
           WHERE name IN ('financial_ingestion', 'wishlist_ingestion', 'dispatch')),
          (SELECT COUNT(*) FROM mer_batch_process_status WHERE name = 'open')",
   )
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(counts, (1, 3, 1));

   let (closed, repeated) = tokio::join!(close_batch(&outbox, first), close_batch(&outbox, first));
   assert!(matches!(
      (closed, repeated),
      (Ok(()), Err(BatchProcessError::BatchNotOpen(id))) | (Err(BatchProcessError::BatchNotOpen(id)), Ok(()))
         if id == first
   ));

   let batch_rows: Vec<(String, Option<String>, String, String, String)> = sqlx::query_as(
      "SELECT b.process_start, b.process_end, s.name, t.name, p.name
       FROM mer_batch_process AS b
       JOIN mer_batch_process_status AS s USING (batch_process_status_id)
       JOIN mer_batch_process_type AS t USING (batch_process_type_id)
       JOIN mer_platform AS p USING (platform_id)
       ORDER BY b.batch_process_id = ?1 DESC",
   )
   .bind(first)
   .fetch_all(&outbox.pool)
   .await
   .unwrap();
   let [closed, open]: [_; 2] = batch_rows.try_into().expect("two batches");
   assert!(closed.1.is_some());
   assert_eq!(
      (&*closed.2, &*closed.3, &*closed.4),
      ("successful", "financial_ingestion", "steam")
   );
   assert!(open.1.is_none());
   assert_eq!(
      (&*open.2, &*open.3, &*open.4),
      ("open", "dispatch", "steam")
   );
   outbox.pool.close().await;
}

#[tokio::test]
async fn batch_open_rejects_an_unseeded_process_type() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let mut transaction = outbox.begin_write().await.unwrap();
   sqlx::query("DELETE FROM mer_batch_process_type WHERE name = 'dispatch'")
      .execute(&mut *transaction)
      .await
      .unwrap();
   let result = BatchProcessHandler
      .open_batch_process(
         &mut transaction,
         Platform::Steam,
         BatchProcessType::Dispatch,
      )
      .await;
   assert!(matches!(result, Err(BatchProcessError::UnknownProcessType)));
   transaction.commit().await.unwrap();
   let counts: (i64, i64) = sqlx::query_as(
      "SELECT
          (SELECT COUNT(*) FROM mer_batch_process),
          (SELECT COUNT(*) FROM mer_batch_process_type WHERE name = 'dispatch')",
   )
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(counts, (0, 0));
   outbox.pool.close().await;
}

#[tokio::test]
async fn closing_a_failed_batch_preserves_its_status_and_end_time() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let batch_id = open_batch(&outbox, BatchProcessType::FinancialIngestion).await;
   let failed_id: i64 = sqlx::query_scalar(
      "SELECT batch_process_status_id FROM mer_batch_process_status WHERE name = 'failed'",
   )
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   sqlx::query(
      "UPDATE mer_batch_process SET batch_process_status_id = ?1 WHERE batch_process_id = ?2",
   )
   .bind(failed_id)
   .bind(batch_id)
   .execute(&outbox.pool)
   .await
   .unwrap();

   assert!(matches!(
      close_batch(&outbox, batch_id).await,
      Err(BatchProcessError::BatchNotOpen(id)) if id == batch_id
   ));

   let state: (i64, Option<String>) = sqlx::query_as(
      "SELECT batch_process_status_id, process_end
       FROM mer_batch_process WHERE batch_process_id = ?1",
   )
   .bind(batch_id)
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(state, (failed_id, None));
   outbox.pool.close().await;
}

#[tokio::test]
async fn failed_error_link_rolls_back_the_status_and_error_together() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let id = open_batch(&outbox, BatchProcessType::FinancialIngestion).await;
   sqlx::query(
      "CREATE TRIGGER reject_link BEFORE INSERT ON mer_batch_process_error
       BEGIN SELECT RAISE(ABORT, 'synthetic link failure'); END",
   )
   .execute(&outbox.pool)
   .await
   .unwrap();
   let mut transaction = outbox.begin_write().await.unwrap();
   let outcome = BatchOutcome::Failed {
      code:    "SYNTHETIC",
      message: "Synthetic failure",
   };
   assert!(matches!(
      BatchProcessHandler
         .close_batch_process(&mut transaction, id, outcome)
         .await,
      Err(BatchProcessError::Sqlx(_))
   ));
   transaction.rollback().await.unwrap();
   let state: (String, Option<String>, i64) = sqlx::query_as(
      "SELECT s.name, b.process_end, (SELECT count(*) FROM mer_error)
       FROM mer_batch_process AS b JOIN mer_batch_process_status AS s USING \
       (batch_process_status_id)
       WHERE batch_process_id = ?1",
   )
   .bind(id)
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(state, (String::from("open"), None, 0));
   outbox.pool.close().await;
}

#[tokio::test]
async fn failed_close_leaves_the_batch_open() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let id = open_batch(&outbox, BatchProcessType::FinancialIngestion).await;
   sqlx::query(
      "CREATE TRIGGER reject_batch_close BEFORE UPDATE ON mer_batch_process
       BEGIN SELECT RAISE(ABORT, 'synthetic batch close failure'); END",
   )
   .execute(&outbox.pool)
   .await
   .unwrap();

   assert!(matches!(
      close_batch(&outbox, id).await,
      Err(BatchProcessError::Sqlx(_))
   ));
   let state: (Option<String>, String) = sqlx::query_as(
      "SELECT b.process_end, s.name
       FROM mer_batch_process AS b
       JOIN mer_batch_process_status AS s USING (batch_process_status_id)
       WHERE b.batch_process_id = ?1",
   )
   .bind(id)
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(state, (None, String::from("open")));
   outbox.pool.close().await;
}

#[tokio::test]
async fn collected_dates_require_a_batch_calendar_day_and_nonnegative_count() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let batch = open_batch(&outbox, BatchProcessType::FinancialIngestion).await;
   for (id, date, count) in [
      (-1, "2025-05-01", 1_i64),
      (batch, "2025-05-01", -1),
      (batch, "2025-02-29", 0),
      (batch, "2025/05/01", 0),
   ] {
      sqlx::query(
         "INSERT INTO steam_collected_date (batch_process_id, date, record_count)
          VALUES (?1, ?2, ?3)",
      )
      .bind(id)
      .bind(date)
      .bind(count)
      .execute(&outbox.pool)
      .await
      .unwrap_err();
   }
   outbox.pool.close().await;
}

async fn open_batch(outbox: &Outbox, process_type: BatchProcessType) -> i64 {
   let mut transaction = outbox.begin_write().await.unwrap();
   let batch = BatchProcessHandler
      .open_batch_process(&mut transaction, Platform::Steam, process_type)
      .await
      .unwrap();
   transaction.commit().await.unwrap();
   batch.id
}

async fn close_batch(outbox: &Outbox, batch_id: i64) -> Result<(), BatchProcessError> {
   let mut transaction = outbox.begin_write().await.unwrap();
   let result = BatchProcessHandler
      .close_batch_process(&mut transaction, batch_id, BatchOutcome::Successful)
      .await;
   if result.is_ok() {
      transaction.commit().await.unwrap();
   } else {
      transaction.rollback().await.unwrap();
   }
   result
}
