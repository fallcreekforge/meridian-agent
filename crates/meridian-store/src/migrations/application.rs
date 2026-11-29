use std::{
   path::Path,
   sync::LazyLock,
};

use sqlx::{
   Connection as _,
   SqlSafeStr as _,
   SqliteConnection,
   migrate::{
      Migration,
      MigrationType,
      Migrator,
   },
   sqlite::SqliteConnectOptions,
};

use crate::OutboxError;

pub(crate) static BOOTSTRAP: LazyLock<Migrator> = LazyLock::new(|| {
   Migrator::with_migrations(vec![Migration::new(
      0,
      "development schema".into(),
      MigrationType::Simple,
      include_str!("../../schema.sql").into_sql_str(),
      false,
   )])
});
pub(crate) const SEEDS: &str = include_str!("../../seeds.sql");

pub(crate) async fn apply(
   path: &Path,
   migrator: &Migrator,
   seeds: &'static str,
) -> Result<(), OutboxError> {
   for migration in migrator.iter() {
      if migration.no_tx && !migration.migration_type.is_down_migration() {
         return Err(OutboxError::NonTransactionalMigration(migration.version));
      }
   }

   // Table rebuilds need foreign keys disabled before the transaction starts.
   // This connection is closed before the runtime pool enables enforcement.
   let options = SqliteConnectOptions::new()
      .filename(path)
      .foreign_keys(false);
   let mut connection = SqliteConnection::connect_with(&options).await?;
   let result = apply_transaction(&mut connection, migrator, seeds).await;
   let closed = connection.close().await;
   result?;
   closed?;
   Ok(())
}

async fn apply_transaction(
   connection: &mut SqliteConnection,
   migrator: &Migrator,
   seeds: &'static str,
) -> Result<(), OutboxError> {
   let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
   let (has_schema, has_history): (bool, bool) = sqlx::query_as(
      "SELECT EXISTS (
          SELECT 1 FROM sqlite_schema
          WHERE name NOT GLOB 'sqlite_*' AND name <> '_sqlx_migrations'
      ), EXISTS (
          SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '_sqlx_migrations'
      )",
   )
   .fetch_one(&mut *transaction)
   .await?;
   if has_schema
      && (!has_history
         || !sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM _sqlx_migrations)")
            .fetch_one(&mut *transaction)
            .await?)
   {
      transaction.rollback().await?;
      return Err(OutboxError::UnversionedDatabase);
   }

   migrator.run(&mut *transaction).await?;
   if !seeds.is_empty() {
      sqlx::raw_sql(seeds).execute(&mut *transaction).await?;
   }
   if sqlx::query("PRAGMA foreign_key_check")
      .fetch_optional(&mut *transaction)
      .await?
      .is_some()
   {
      transaction.rollback().await?;
      return Err(OutboxError::ForeignKeyViolation);
   }
   transaction.commit().await?;
   Ok(())
}
