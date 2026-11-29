use sqlx::SqlitePool;

/// An owned handle to the shared outbox for outbound delivery.
pub struct Dispatch {
   #[expect(dead_code)]
   pool: SqlitePool,
}

impl Dispatch {
   pub(crate) fn new(pool: SqlitePool) -> Self {
      Self { pool }
   }
}
