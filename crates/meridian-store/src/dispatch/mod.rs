mod steam;

use sqlx::SqlitePool;

use crate::{
   Platform,
   dispatch::steam::SteamDispatcher,
};

/// The outbox's dispatch contract.
///
/// Store-backed dispatch operations use the outbox pool. A dispatch state
/// change and any related batch records share the same transaction.
pub trait Dispatch: Send + Sync {}

pub struct CombinedDispatcher {
   #[expect(dead_code)]
   pool:       SqlitePool,
   #[expect(dead_code)]
   collectors: Vec<Box<dyn Dispatch>>,
}

impl CombinedDispatcher {
   pub(crate) fn new(pool: SqlitePool, platforms: &[Platform]) -> Self {
      let collectors = platforms
         .iter()
         .map(|platform| -> Box<dyn Dispatch> {
            match *platform {
               Platform::Steam => Box::new(SteamDispatcher),
            }
         })
         .collect();

      Self { pool, collectors }
   }
}

impl Dispatch for CombinedDispatcher {}
