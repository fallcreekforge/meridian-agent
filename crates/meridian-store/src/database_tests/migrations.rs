use std::fs;

use sqlx::{
   Connection as _,
   error::DatabaseError,
   migrate::MigrateError,
};

use super::support::TestDatabase;
use crate::{
   Outbox,
   OutboxError,
   migrations::BUNDLED,
};

const INITIAL: &str = include_str!("../../tests/fixtures/database.sql");
const REBUILD: &str = include_str!("../../tests/fixtures/rebuild.sql");
const INITIAL_SCHEMA: (&str, &str) = (
   "20261111224827_initial_schema.sql",
   include_str!("../../migrations/20261111224827_initial_schema.sql"),
);

#[tokio::test]
async fn bundled_startup_initializes_history_and_lookup_rows() {
   let database = TestDatabase::new();
   let outbox = Outbox::open(&database.path).await.unwrap();
   let versions: Vec<i64> =
      sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
         .fetch_all(&outbox.pool)
         .await
         .unwrap();
   let expected: Vec<i64> = BUNDLED
      .iter()
      .filter(|migration| !migration.migration_type.is_down_migration())
      .map(|migration| migration.version)
      .collect();
   assert_eq!(versions, expected);
   let seeds: (bool, bool, bool) = sqlx::query_as(
      "SELECT EXISTS (SELECT 1 FROM mer_platform WHERE name = 'steam'),
              EXISTS (SELECT 1 FROM mer_batch_process_status WHERE name = 'open'),
              EXISTS (SELECT 1 FROM mer_batch_process_status WHERE name = 'closed')",
   )
   .fetch_one(&outbox.pool)
   .await
   .unwrap();
   assert_eq!(seeds, (true, true, true));
   outbox.pool.close().await;
}

#[tokio::test]
async fn upgrading_inserts_missing_seeds_and_preserves_batch_data() {
   let database = TestDatabase::new();
   let initial = database.migrator(&[INITIAL_SCHEMA]).await;
   let previous = Outbox::open_with_migrator(&database.path, &initial, "")
      .await
      .unwrap();
   sqlx::raw_sql(
      "INSERT INTO mer_platform (platform_id, name) VALUES (17, 'steam');
       INSERT INTO mer_batch_process_status (batch_process_status_id, name) VALUES (41, 'open');
       INSERT INTO mer_batch_process_type (batch_process_type_id, name)
       VALUES (13, 'synthetic collection');
       INSERT INTO mer_batch_process
          (batch_process_id, process_start, batch_process_type_id,
           batch_process_status_id, platform_id)
       VALUES (1, CURRENT_TIMESTAMP, 13, 41, 17);
       INSERT INTO steam_partner_highwatermark (value, batch_process_id) VALUES ('12345', 1);
       INSERT INTO mer_application (application_id, steam_app_id) VALUES (7, 42);
       INSERT INTO steam_detailed_sales_result
          (application_id, batch_process_id, date, net_sales_usd)
       VALUES (7, '1', '2026-11-01', '12.3456');",
   )
   .execute(&previous.pool)
   .await
   .unwrap();
   previous.pool.close().await;

   for _ in 0..2_usize {
      let reopened = Outbox::open(&database.path).await.unwrap();
      let ids: (i64, i64, i64) = sqlx::query_as(
         "SELECT p.platform_id, s.batch_process_status_id, t.batch_process_type_id
          FROM mer_batch_process AS b
          JOIN mer_platform AS p USING (platform_id)
          JOIN mer_batch_process_status AS s USING (batch_process_status_id)
          JOIN mer_batch_process_type AS t USING (batch_process_type_id)
          WHERE b.batch_process_id = 1 AND p.name = 'steam' AND s.name = 'open'",
      )
      .fetch_one(&reopened.pool)
      .await
      .unwrap();
      assert_eq!(ids, (17, 41, 13));
      let (batch_id, watermark, date, amount): (i64, String, String, String) = sqlx::query_as(
         "SELECT r.batch_process_id, w.value, r.date, r.net_sales_usd
          FROM steam_detailed_sales_result AS r
          JOIN steam_partner_highwatermark AS w USING (batch_process_id)
          WHERE r.application_id = 7",
      )
      .fetch_one(&reopened.pool)
      .await
      .unwrap();
      assert_eq!(batch_id, 1);
      assert_eq!(watermark, "12345");
      assert_eq!(date, "2026-11-01");
      assert_eq!(amount, "12.3456");
      let counts: (i64, i64, i64) = sqlx::query_as(
         "SELECT (SELECT count(*) FROM mer_platform WHERE name = 'steam'),
                 (SELECT count(*) FROM mer_batch_process_status WHERE name = 'open'),
                 (SELECT count(*) FROM mer_batch_process_status WHERE name = 'closed')",
      )
      .fetch_one(&reopened.pool)
      .await
      .unwrap();
      assert_eq!(counts, (1, 1, 1));
      reopened.pool.close().await;
   }
}

#[tokio::test]
async fn duplicate_checkpoints_roll_back_the_upgrade() {
   let database = TestDatabase::new();
   let initial = database.migrator(&[INITIAL_SCHEMA]).await;
   let previous = Outbox::open_with_migrator(&database.path, &initial, "")
      .await
      .unwrap();
   sqlx::raw_sql(
      "INSERT INTO mer_platform VALUES (17, 'steam');
       INSERT INTO mer_batch_process_type VALUES (13, 'synthetic collection');
       INSERT INTO mer_batch_process_status VALUES (41, 'open');
       INSERT INTO mer_batch_process
          (batch_process_id, process_start, batch_process_type_id,
           batch_process_status_id, platform_id)
       VALUES (1, CURRENT_TIMESTAMP, 13, 41, 17);
       INSERT INTO steam_partner_highwatermark (value, batch_process_id)
       VALUES ('12345', 1), ('12346', 1);",
   )
   .execute(&previous.pool)
   .await
   .unwrap();
   previous.pool.close().await;

   assert!(matches!(
      Outbox::open(&database.path).await,
      Err(OutboxError::Migration(MigrateError::ExecuteMigration(error, _)))
         if error.as_database_error().is_some_and(DatabaseError::is_unique_violation)
   ));
   let reopened = Outbox::open_with_migrator(&database.path, &initial, "")
      .await
      .unwrap();
   let checkpoints: Vec<String> = sqlx::query_scalar(
      "SELECT value FROM steam_partner_highwatermark WHERE batch_process_id = 1 ORDER BY value",
   )
   .fetch_all(&reopened.pool)
   .await
   .unwrap();
   assert_eq!(checkpoints, ["12345", "12346"]);
   reopened.pool.close().await;
}

#[tokio::test]
async fn failed_seed_rolls_back_pending_migrations_and_history() {
   let database = TestDatabase::new();
   let migrator = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let seeds = "INSERT INTO test_parent VALUES (1, 'synthetic seed');
                INSERT INTO test_parent VALUES (1, 'synthetic duplicate');";
   let result = Outbox::open_with_migrator(&database.path, &migrator, seeds).await;
   assert!(matches!(result, Err(OutboxError::Sqlx(_))));

   let mut connection = database.connection().await;
   let count: i64 =
      sqlx::query_scalar("SELECT count(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'")
         .fetch_one(&mut connection)
         .await
         .unwrap();
   assert_eq!(count, 0);
   connection.close().await.unwrap();
}

#[tokio::test]
async fn reopening_skips_applied_migrations_and_ignores_checksum_file() {
   let database = TestDatabase::new();
   let migrator = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let outbox = Outbox::open_with_migrator(&database.path, &migrator, "")
      .await
      .unwrap();
   sqlx::query("INSERT INTO test_parent VALUES (1, 'synthetic parent')")
      .execute(&outbox.pool)
      .await
      .unwrap();
   outbox.pool.close().await;
   let reopened = Outbox::open_with_migrator(&database.path, &migrator, "")
      .await
      .unwrap();
   let counts: (i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM _sqlx_migrations), (SELECT count(*) FROM test_parent)",
   )
   .fetch_one(&reopened.pool)
   .await
   .unwrap();
   assert_eq!(counts, (1, 1));
   reopened.pool.close().await;
}

#[tokio::test]
async fn table_rebuild_preserves_referencing_rows_and_runtime_foreign_keys() {
   let database = TestDatabase::new();
   let original = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let outbox = Outbox::open_with_migrator(&database.path, &original, "")
      .await
      .unwrap();
   sqlx::raw_sql(
      "INSERT INTO test_parent VALUES (1, 'synthetic parent'); INSERT INTO test_child VALUES (1, \
       1);",
   )
   .execute(&outbox.pool)
   .await
   .unwrap();
   outbox.pool.close().await;

   let upgrade = database.migrator(&[("2_rebuild.sql", REBUILD)]).await;
   let reopened = Outbox::open_with_migrator(&database.path, &upgrade, "")
      .await
      .unwrap();
   let counts: (i64, i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM _sqlx_migrations), (SELECT count(*) FROM test_parent), \
       (SELECT count(*) FROM test_child)",
   )
   .fetch_one(&reopened.pool)
   .await
   .unwrap();
   assert_eq!(counts, (2, 1, 1));
   let error = sqlx::query("INSERT INTO test_child VALUES (2, 99)")
      .execute(&reopened.pool)
      .await
      .expect_err("runtime foreign keys must be enabled");
   assert!(
      error
         .as_database_error()
         .is_some_and(DatabaseError::is_foreign_key_violation)
   );
   reopened.pool.close().await;
}

#[tokio::test]
async fn failed_batch_rolls_back_schema_and_history_and_releases_the_database() {
   let database = TestDatabase::new();
   let valid = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let invalid = database
      .migrator(&[(
         "2_invalid.sql",
         "CREATE TABLE partial (id INTEGER); INVALID SYNTHETIC SQL;",
      )])
      .await;
   let result = Outbox::open_with_migrator(&database.path, &invalid, "").await;
   assert!(matches!(result, Err(OutboxError::Migration(_))));
   let mut connection = database.connection().await;
   let count: i64 =
      sqlx::query_scalar("SELECT count(*) FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'")
         .fetch_one(&mut connection)
         .await
         .unwrap();
   assert_eq!(count, 0);
   connection.close().await.unwrap();
   let outbox = Outbox::open_with_migrator(&database.path, &valid, "")
      .await
      .unwrap();
   outbox.pool.close().await;
}

#[tokio::test]
async fn foreign_key_failure_rolls_back_the_pending_migration() {
   let database = TestDatabase::new();
   let original = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let outbox = Outbox::open_with_migrator(&database.path, &original, "")
      .await
      .unwrap();
   outbox.pool.close().await;
   let invalid = database
      .migrator(&[("2_orphan.sql", "INSERT INTO test_child VALUES (1, 99);")])
      .await;
   let result = Outbox::open_with_migrator(&database.path, &invalid, "").await;
   assert!(matches!(result, Err(OutboxError::ForeignKeyViolation)));
   let reopened = Outbox::open_with_migrator(&database.path, &original, "")
      .await
      .unwrap();
   let counts: (i64, i64) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM _sqlx_migrations), (SELECT count(*) FROM test_child)",
   )
   .fetch_one(&reopened.pool)
   .await
   .unwrap();
   assert_eq!(counts, (1, 0));
   reopened.pool.close().await;
}

#[tokio::test]
async fn populated_database_without_history_is_rejected_without_changes() {
   let database = TestDatabase::new();
   let mut connection = database.connection().await;
   sqlx::raw_sql(INITIAL)
      .execute(&mut connection)
      .await
      .unwrap();
   sqlx::query("INSERT INTO test_parent VALUES (1, 'synthetic parent')")
      .execute(&mut connection)
      .await
      .unwrap();
   connection.close().await.unwrap();
   assert!(matches!(
      Outbox::open(&database.path).await,
      Err(OutboxError::UnversionedDatabase)
   ));
   let mut connection = database.connection().await;
   let state: (i64, bool) = sqlx::query_as(
      "SELECT (SELECT count(*) FROM test_parent), EXISTS (SELECT 1 FROM sqlite_schema WHERE name \
       = '_sqlx_migrations')",
   )
   .fetch_one(&mut connection)
   .await
   .unwrap();
   assert_eq!(state, (1, false));
   connection.close().await.unwrap();
}

#[tokio::test]
async fn modified_applied_migration_is_rejected() {
   let database = TestDatabase::new();
   let original = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let outbox = Outbox::open_with_migrator(&database.path, &original, "")
      .await
      .unwrap();
   outbox.pool.close().await;
   let changed = format!("{INITIAL}\n-- synthetic history edit\n");
   let modified = database.migrator(&[("1_initial.sql", &changed)]).await;
   assert!(matches!(
      Outbox::open_with_migrator(&database.path, &modified, "").await,
      Err(OutboxError::Migration(MigrateError::VersionMismatch(1)))
   ));
   let reopened = Outbox::open_with_migrator(&database.path, &original, "")
      .await
      .unwrap();
   reopened.pool.close().await;
}

#[tokio::test]
async fn missing_applied_migration_is_rejected() {
   let database = TestDatabase::new();
   let original = database.migrator(&[("1_initial.sql", INITIAL)]).await;
   let outbox = Outbox::open_with_migrator(&database.path, &original, "")
      .await
      .unwrap();
   outbox.pool.close().await;
   fs::remove_file(database.directory.join("migrations/1_initial.sql")).unwrap();
   let incomplete = database.migrator(&[("2_rebuild.sql", REBUILD)]).await;
   assert!(matches!(
      Outbox::open_with_migrator(&database.path, &incomplete, "").await,
      Err(OutboxError::Migration(MigrateError::VersionMissing(1)))
   ));
}

#[tokio::test]
async fn nontransactional_migration_is_rejected() {
   let database = TestDatabase::new();
   let migrator = database
      .migrator(&[(
         "1_unwrapped.sql",
         "-- no-transaction\nCREATE TABLE unwrapped (id INTEGER);",
      )])
      .await;
   assert!(matches!(
      Outbox::open_with_migrator(&database.path, &migrator, "").await,
      Err(OutboxError::NonTransactionalMigration(1))
   ));
}
