use std::fs;

use sqlx::error::DatabaseError;

use super::support::TestDatabase;
use crate::{
   BatchProcessError,
   Outbox,
   OutboxError,
   Platform,
   batches,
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
   let mut transaction = outbox.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
   let batch_id =
      batches::open_in_transaction(&mut transaction, Platform::Steam, "synthetic batch")
         .await
         .unwrap();
   sqlx::query("INSERT INTO test_parent (id, name) VALUES (1, 'synthetic parent')")
      .execute(&mut *transaction)
      .await
      .unwrap();
   batches::close_in_transaction(&mut transaction, batch_id)
      .await
      .unwrap();
   sqlx::query("INSERT INTO test_child (id, parent_id) VALUES (1, 99)")
      .execute(&mut *transaction)
      .await
      .expect_err("the second write must fail");
   transaction.rollback().await.unwrap();

   let counts: (i64, i64, i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM test_parent),
              (SELECT count(*) FROM test_child),
              (SELECT count(*) FROM mer_batch_process),
              (SELECT count(*) FROM mer_batch_process_type)",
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
async fn batches_open_and_close_independently() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let batches = outbox.batch_process_handler();
   let (first, second) = tokio::join!(
      batches.open_batch_process(Platform::Steam, "synthetic collection"),
      batches.open_batch_process(Platform::Steam, "synthetic collection"),
   );
   let first = first.unwrap();
   let second = second.unwrap();
   assert_ne!(first, second);
   let counts: (i64, i64, i64) = sqlx::query_as(
      "SELECT
          (SELECT COUNT(*) FROM mer_platform WHERE name = 'steam'),
          (SELECT COUNT(*) FROM mer_batch_process_type WHERE name = 'synthetic collection'),
          (SELECT COUNT(*) FROM mer_batch_process_status WHERE name = 'open')",
   )
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(counts, (1, 1, 1));

   let (closed, repeated) = tokio::join!(
      batches.close_batch_process(first),
      batches.close_batch_process(first),
   );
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
      ("closed", "synthetic collection", "steam")
   );
   assert!(open.1.is_none());
   assert_eq!(
      (&*open.2, &*open.3, &*open.4),
      ("open", "synthetic collection", "steam")
   );
   outbox.pool.close().await;
}

#[tokio::test]
async fn failed_open_rolls_back_batch_and_process_type() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let batches = outbox.batch_process_handler();
   sqlx::query(
      "CREATE TRIGGER reject_batch_open BEFORE INSERT ON mer_batch_process
       BEGIN SELECT RAISE(ABORT, 'synthetic batch open failure'); END",
   )
   .execute(&outbox.pool)
   .await
   .unwrap();

   let result = batches
      .open_batch_process(Platform::Steam, "synthetic collection")
      .await;
   assert!(matches!(result, Err(BatchProcessError::Sqlx(_))));
   let counts: (i64, i64) = sqlx::query_as(
      "SELECT
          (SELECT COUNT(*) FROM mer_batch_process),
          (SELECT COUNT(*) FROM mer_batch_process_type)",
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
   let batches = outbox.batch_process_handler();
   let batch_id = batches
      .open_batch_process(Platform::Steam, "synthetic collection")
      .await
      .unwrap();
   let failed_id: i64 = sqlx::query_scalar(
      "INSERT INTO mer_batch_process_status (name) VALUES ('failed')
       RETURNING batch_process_status_id",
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
      batches.close_batch_process(batch_id).await,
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
async fn failed_close_leaves_the_batch_open() {
   let database = TestDatabase::new();
   let outbox = database.open().await;
   let batches = outbox.batch_process_handler();
   let id = batches
      .open_batch_process(Platform::Steam, "synthetic collection")
      .await
      .unwrap();
   sqlx::query(
      "CREATE TRIGGER reject_batch_close BEFORE UPDATE ON mer_batch_process
       BEGIN SELECT RAISE(ABORT, 'synthetic batch close failure'); END",
   )
   .execute(&outbox.pool)
   .await
   .unwrap();

   assert!(matches!(
      batches.close_batch_process(id).await,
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
