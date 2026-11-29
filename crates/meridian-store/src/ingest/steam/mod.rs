use sqlx::SqlitePool;

/// SQLite ingestion handle for data collected from Steam.
pub struct Ingestion {
   #[expect(dead_code)]
   pool: SqlitePool,
}

impl Ingestion {
   pub(crate) fn new(pool: SqlitePool) -> Self {
      Self { pool }
   }
}
